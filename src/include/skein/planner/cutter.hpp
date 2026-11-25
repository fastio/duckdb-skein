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

//! DistributedScan::plan_summary of `op`, its operators from depth `depth` on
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
	//! skein_broadcast_max_bytes; 0: no join runs on the workers
	idx_t broadcast_max_bytes = 0;
	//! Whether the scan with this table index is small enough to broadcast (CanBroadcast)
	duckdb::unordered_map<idx_t, bool> broadcastable;

	void Visit(unique_ptr<duckdb::LogicalOperator> &op);
	void Note(string kind, string detail);

	// planner-normalize
	//! Whether workers may evaluate the expressions of `op`, which are prepared for them on the way (constants
	//! for what only this query knows). `below_aggregate`: the workers aggregate what `op` produces. Otherwise
	//! `why` says what keeps it here.
	bool WorkersCanEvaluate(duckdb::LogicalOperator &op, bool below_aggregate, string &why);
	//! Whether workers may run `op` on top of its child: the child is a scan chain and they may evaluate
	//! everything in both. Notes the reason under `note_kind` when it is the expressions that prevent it.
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

	//! Turns `subtree` into the sub-plan of a distributed scan: swaps its iceberg_cluster scan for a
	//! skein_split_scan, serializes it and checks that it survives the round trip. On success `subtree` is taken.
	//! Otherwise it is left as it was and nullptr is returned.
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
	//! deserialized final stage of `shuffle`, serializes and checks the round trip. Only then writes
	//! serialized_plan / plan_text / plan_summary / output_types; false leaves `shuffle` untouched and says `why`.
	bool ExtendStage(ShuffleStage &shuffle, duckdb::TableIndex gather_index,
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
