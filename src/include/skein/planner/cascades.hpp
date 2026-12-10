// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// planner-cascades
//
// The Cascades optimizer (src/cascades, a library that knows nothing of DuckDB) given the plans of DuckDB: the
// optimized logical plan of a statement becomes the steps the library searches (ingest.cpp), the scans bring
// their statistics along (leaf_stats.cpp), and the plan the search chose is printed (explain.cpp). Only these
// files of src/planner and search.cpp include both DuckDB and skein/cascades.
//
// Every statement over scans the workers can read is planned this way (search.cpp): the chosen plan becomes the
// plan of the statement, with the stages the workers run (lower.cpp), and is shown by EXPLAIN and by
// skein_cascades_last(). A statement the search cannot plan runs on this node.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/unordered_map.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/column_binding.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "skein/cascades/optimizer.hpp"
#include "skein/cascades/statistics_derivation.hpp"
#include "skein/iceberg/backend.hpp"

namespace skein {

using duckdb::idx_t;
using duckdb::string;
using duckdb::unique_ptr;
using duckdb::vector;

struct Planning;

//! The nodes a statement is planned for at most
static constexpr idx_t CASCADES_MAX_NODES = 256;

//! The name of a column in the steps: "t<table index>.c<column index>", the same for a binding wherever it is
string CascadesColumnName(const duckdb::ColumnBinding &binding);
//! What the buckets of `bucket` are called in the steps when the table is read by `count` of them (its own count,
//! or a divisor of it); the same for two tables whose equal values are then in the same bucket
string BucketHashName(const IcebergBucketColumn &bucket, idx_t count);

//! What a step that no operator of DuckDB stands for was made as
enum class SyntheticKind : uint8_t {
	//! Below a side of a join: computes the keys of its condition that are no plain columns
	JOIN_KEY_PROJECTION,
	//! Below an aggregate: computes the group keys that are no plain columns
	GROUP_KEY_PROJECTION,
	//! Above an aggregate: gives the group keys, which keep their input names through the aggregation, the names
	//! DuckDB has for them
	AGGREGATE_RENAME,
	//! The UNION ALL below the DISTINCT that a UNION is made of
	DISTINCT_UNION,
	//! Above an ORDER BY that returns only some of its columns: drops the others
	ORDER_PROJECTION
};

//! The origins of synthetic steps start here; those of operators count from 1 (0: a step a rule made)
static constexpr uint64_t SYNTHETIC_ORIGIN_BASE = uint64_t(1) << 32;

//! A step that stands for an operator of the plan
struct OperatorOrigin {
	explicit OperatorOrigin(duckdb::LogicalOperator &op_p) : op(op_p) {
	}
	duckdb::reference<duckdb::LogicalOperator> op;
	//! The step is a leaf that stands for the operator and all below it
	bool opaque = false;
	//! Only this node can run it: a scan of a table of this database, the result of a CTE, a DELIM join
	bool initiator_only = false;
	//! Why only this node can run it, when that is what it evaluates (sleep_ms(), a function of this session)
	string initiator_reason;
};

//! A step that ingestion made up
struct SyntheticOrigin {
	SyntheticOrigin(SyntheticKind kind_p, duckdb::LogicalOperator &op_p) : kind(kind_p), op(op_p) {
	}
	SyntheticKind kind;
	//! The operator it was made for
	duckdb::reference<duckdb::LogicalOperator> op;
	//! JOIN_KEY_PROJECTION: the side of the join, 0 or 1
	idx_t side = 0;
	//! The columns it computes, under bindings of a table index of its own, and what computes them from the
	//! columns below
	vector<duckdb::ColumnBinding> bindings;
	vector<unique_ptr<duckdb::Expression>> expressions;
};

//! One plan that is searched on its own: the body of a materialized CTE, or what is left of the statement
struct IngestedPlan {
	//! "main", or "cte <name>"
	string name;
	cascades::PlanInput plan;
	//! Of a CTE body: the index its readers know it by
	duckdb::TableIndex cte_index;
	bool is_cte = false;
	//! Of a CTE body: the operator that materializes it
	duckdb::optional_ptr<duckdb::LogicalOperator> cte;
};

//! Where the body of a materialized CTE leaves its rows when it runs in stages
struct CtePlace {
	//! 0: the rows have to come to this node
	idx_t node_count = 0;
	//! On several nodes: the columns of the CTE that the rows are spread by, by position, and the type each is
	//! hashed as (empty: as it is)
	vector<idx_t> keys;
	cascades::Names hash_types;
};

//! The plan of a statement as steps of the Cascades library, and the way back from them
class Ingestion {
public:
	Ingestion(duckdb::OptimizerExtensionInput &input, Planning &planning, idx_t node_count,
	          const cascades::TableStatisticsHints &hints, bool has_hints);

	//! Turns the plan below `root` into steps. The operators stay as they are.
	void Ingest(duckdb::LogicalOperator &root);

	//! The plans to search, each CTE body before its readers
	vector<IngestedPlan> plans;

	//! Null for an origin that is not in the tables
	duckdb::optional_ptr<const OperatorOrigin> FindOperator(uint64_t origin) const;
	duckdb::optional_ptr<const SyntheticOrigin> FindSynthetic(uint64_t origin) const;
	//! False for a name that ingestion gave no column
	bool FindBinding(const string &name, duckdb::ColumnBinding &binding) const;

	//! What a reader calls the column: the column of the table for one that a scan returns or that is passed on
	//! under another binding, the expression for one that is computed. The name itself when ingestion has none.
	const string &DisplayName(const string &name) const;
	//! `text` with every column name ("t3.c1") that has a display name replaced by it
	string WithDisplayNames(const string &text) const;
	//! The display names as a JSON object by column name
	string DisplayNamesJson() const;

	//! The statistics that ingestion has for the step of a leaf, or null
	const cascades::ExpressionStatistics *LeafStatistics(uint64_t origin) const;
	//! The readers of CTEs among the leaves: their rows are those of the CTE body, which are known once it is
	//! searched
	duckdb::unordered_map<uint64_t, idx_t> cte_readers;
	//! Of them, those that are reads the search places (IngestCteRef): the body of their CTE may run in stages of
	//! the distributed scan that reads it
	std::unordered_set<uint64_t> cte_reads;
	//! Set before Ingest: the CTEs whose rows come to this node whatever reads them, by their index
	std::unordered_set<idx_t> local_ctes;
	//! The reads of the CTE `cte_index` can only run on this node from here on: its body has what only this node
	//! runs, or returns its rows in an order
	void KeepCteLocal(idx_t cte_index);
	//! Before `plan` is searched: tells its reads of the CTEs in `places` (by CTE index) where the rows are
	void PlaceCteReads(const cascades::PlanInput &plan, const duckdb::unordered_map<idx_t, CtePlace> &places);
	//! What DuckDB expects a filter to keep of its input, by the origin of the filter step
	duckdb::unordered_map<uint64_t, double> filter_selectivity;

	//! What the plan is put back together from (lower.cpp)
	const vector<OperatorOrigin> &Operators() const {
		return operators;
	}
	const vector<SyntheticOrigin> &Synthetics() const {
		return synthetics;
	}
	//! The origins of the steps that only this node can run
	std::unordered_set<uint64_t> InitiatorOnlyOrigins() const {
		std::unordered_set<uint64_t> result;
		for (idx_t i = 0; i < operators.size(); i++) {
			if (operators[i].initiator_only) {
				result.insert(i + 1);
			}
		}
		return result;
	}
	//! Per aggregate, by its origin: the column each of its groups is a key under in the steps (the column of the
	//! input, or the one a projection below computes)
	duckdb::unordered_map<uint64_t, vector<string>> aggregate_keys;
	//! Per join, by its origin: the columns of its inputs as the statement has them
	duckdb::unordered_map<uint64_t, vector<cascades::Names>> join_inputs;
	//! The reads DuckDB linked runtime filters to, by the filters of the scan: the origin of the Read step
	duckdb::unordered_map<const void *, uint64_t> filtered_reads;
	//! Per read of an Iceberg table whose files are in buckets, by its origin: the columns the read returns that
	//! they are in buckets by, each under the name the steps have for it
	duckdb::unordered_map<uint64_t, vector<std::pair<string, IcebergBucketColumn>>> read_buckets;
	//! What those buckets are called in the steps (ReadInfo::bucket_hashes), each once, in the order found
	cascades::Names bucket_hashes;
	//! The steps of those reads
	vector<cascades::Step *> bucket_reads;

private:
	struct Sub {
		cascades::PlanInput plan;
		cascades::Header header;
	};

	Sub IngestOperator(duckdb::LogicalOperator &op);
	Sub IngestGet(duckdb::LogicalOperator &op);
	Sub IngestConstantTable(duckdb::LogicalOperator &op, double rows);
	Sub IngestFilter(duckdb::LogicalOperator &op);
	Sub IngestProjection(duckdb::LogicalOperator &op);
	Sub IngestJoin(duckdb::LogicalOperator &op);
	Sub IngestAggregate(duckdb::LogicalOperator &op);
	Sub IngestOrder(duckdb::LogicalOperator &op);
	Sub IngestTopN(duckdb::LogicalOperator &op);
	Sub IngestLimit(duckdb::LogicalOperator &op);
	Sub IngestDistinct(duckdb::LogicalOperator &op);
	Sub IngestWindow(duckdb::LogicalOperator &op);
	Sub IngestSetOperation(duckdb::LogicalOperator &op);
	Sub IngestMaterializedCte(duckdb::LogicalOperator &op);
	Sub IngestCteRef(duckdb::LogicalOperator &op);
	//! A step no rule looks into, over the steps of the inputs of `op`
	Sub IngestUnknown(duckdb::LogicalOperator &op);
	Sub IngestUnknownOver(duckdb::LogicalOperator &op, vector<Sub> inputs);
	//! `op` and all below it as one leaf that only this node runs
	Sub IngestOpaqueLeaf(duckdb::LogicalOperator &op, const string &what);

	uint64_t AddOperator(duckdb::LogicalOperator &op);
	SyntheticOrigin &AddSynthetic(SyntheticKind kind, duckdb::LogicalOperator &op, uint64_t &origin);
	//! The header of the columns `op` returns, and their names remembered
	cascades::Header HeaderOf(duckdb::LogicalOperator &op);
	cascades::HeaderColumn ColumnOf(const duckdb::ColumnBinding &binding, const duckdb::LogicalType &type);
	//! A step with the name and the headers set
	std::shared_ptr<cascades::Step> MakeStep(cascades::StepKind kind, const string &name, uint64_t origin,
	                                         const vector<Sub> &inputs, cascades::Header output_header);
	//! An Expression step over `input` that passes its columns on and computes `expressions` as the columns
	//! `bindings` besides
	Sub AddKeyProjection(Sub input, SyntheticKind kind, duckdb::LogicalOperator &op, idx_t side,
	                     vector<unique_ptr<duckdb::Expression>> expressions);

	void SetReadStatistics(duckdb::LogicalOperator &op, cascades::Step &step);
	//! Tells the step of a read of an Iceberg table which of its columns the files are in buckets by
	void SetReadBuckets(duckdb::LogicalOperator &op, cascades::Step &step);
	//! Once all reads are known: tells the reads whose tables have different numbers of buckets of a column of
	//! the same type that they can also be read by the buckets of a common divisor of the two counts
	void FoldReadBuckets();
	//! The materialized CTEs whose bodies were ingested, by index
	duckdb::unordered_map<idx_t, string> cte_names;

	duckdb::OptimizerExtensionInput &input;
	duckdb::ClientContext &context;
	Planning &planning;
	idx_t node_count;
	const cascades::TableStatisticsHints &hints;
	bool has_hints;

	vector<OperatorOrigin> operators;
	vector<SyntheticOrigin> synthetics;
	duckdb::unordered_map<string, duckdb::ColumnBinding> binding_of_name;
	duckdb::unordered_map<string, string> display_names;
	//! Sets the display name of `name` to that of the column `expr` is, or to its text
	void SetDisplayName(const string &name, const duckdb::Expression &expr);
	duckdb::unordered_map<uint64_t, cascades::ExpressionStatistics> leaf_statistics;
};

//! The expressions of DuckDB as nodes of the actions of a step
class DagBuilder {
public:
	explicit DagBuilder(cascades::ActionsDag &dag_p) : dag(dag_p) {
	}

	//! The input node of a column of the header below, made once
	size_t Input(const cascades::HeaderColumn &column);
	//! The node of `expr`; a reference to a column that `Input` was not given becomes a constant
	size_t Add(const duckdb::Expression &expr);
	//! The node as an output under `name`: itself when it is the input of that name, else an alias of it
	void Output(size_t node, const string &name, const string &type);

	bool has_nondeterministic = false;

private:
	cascades::ActionsDag &dag;
	duckdb::unordered_map<string, size_t> input_nodes;
};

//! The width of a value of the type when no statistics give it, as the planner estimates rows elsewhere
//! (EstimateRowWidth): the size of a fixed-width value, an assumed length for strings and lists
double CascadesTypeWidth(const duckdb::LogicalType &type);

//! One search of a statement, as skein_cascades_last() and EXPLAIN show it
struct CascadesSearchResult {
	//! "main", or "cte <name>"
	string name;
	idx_t node_count = 0;
	idx_t tasks = 0;
	idx_t groups = 0;
	//! The search of this plan, from its steps to the chosen plan
	int64_t micros = 0;
	//! The ingestion of the statement, all its plans together
	int64_t ingest_micros = 0;
	//! Empty, or why there is no plan
	string error;
	//! The chosen plan as text: per step its description, distribution, rows and the cost of its subtree
	string plan_text;
	//! The memo after the search, as text
	string memo_dump;
	//! The search as the expected output of a case (test/cascades/FORMAT.md), without the tasks
	string result_json;
	//! The memo after ingestion as a case file
	string case_file;
	//! The leaves only this node can run that the chosen plan has an exchange above; empty when there is none
	vector<string> initiator_violations;
	//! The display names of the columns (Ingestion::DisplayNamesJson)
	string columns_json;
	//! The statement was searched again: the plans that were chosen first had an exchange above what only this
	//! node can run
	bool researched = false;
	//! Why it was; empty when it was not
	string researched_for;
	//! Of the statement: why it runs on this node and not as the chosen plans have it; empty when it runs as they do
	string fallback;
};

//! The chosen plan as text, a line per step
string RenderCascadesPlan(const cascades::PlanNode &plan, const cascades::Memo &memo);
//! The leaves of `plan` that only this node can run and that have an exchange on their way to the root
vector<string> FindInitiatorViolations(const cascades::PlanNode &plan, const Ingestion &ingestion);
//! Throws InternalException when a column name of `plan` has no binding, or a step that came from ingestion has an
//! origin that is in neither table
void VerifyCascadesPlan(const cascades::PlanNode &plan, const Ingestion &ingestion);

//! What PlanWithCascades made of a statement
enum class CascadesOutcome : uint8_t {
	//! It reads nothing of the cluster: there is nothing to plan
	NOT_PLANNED,
	//! skein_cascades_ingest: its plans were written as case files, and it is not run
	INGESTED,
	//! The plan is the chosen one now, with the distributed scans the workers run
	LOWERED,
	//! No plan was chosen, or it cannot be run: the plan is as it was, and the notes of the planning say why
	FAILED,
	//! skein_fallback = local, and the workers would only scan: the plan is as it was, as the session asked
	KEPT_LOCAL
};
//! Plans `plan` with the Cascades optimizer, puts the chosen plan in its place, and keeps what came of the search
//! for skein_cascades_last(). Never throws for a statement it cannot plan.
CascadesOutcome PlanWithCascades(duckdb::OptimizerExtensionInput &input, unique_ptr<duckdb::LogicalOperator> &plan,
                                 Planning &planning);

//! A chosen plan and the memo it is of
struct LoweringInput {
	LoweringInput(const cascades::PlanNode &plan_p, const cascades::Memo &memo_p,
	              const cascades::PlanNode *single_p = nullptr)
	    : plan(plan_p), memo(memo_p), single(single_p) {
	}
	const cascades::PlanNode &plan;
	const cascades::Memo &memo;
	//! Of the body of a materialized CTE: it runs as stages of the distributed scan that reads it (PlaceCtes)
	bool staged = false;
	//! Of the body of a materialized CTE whose `plan` leaves its rows on the nodes: its plan with the rows on one
	//! node, which is the one that runs when the body is not staged
	const cascades::PlanNode *single = nullptr;
	//! The plan that runs
	const cascades::PlanNode &Runs() const {
		return !staged && single ? *single : plan;
	}
};
//! Says of each CTE body among `plans` (those of `ingestion`, in its order) where it runs: in stages of the
//! distributed scan that all of its readers are in (`staged`), or on its own, with its rows brought to this node
//! for them. Returns the CTEs, by index, that are neither: some of their readers are in a distributed scan and
//! others not, or in another one. The statement is searched again with those kept on this node.
vector<idx_t> PlaceCtes(const Ingestion &ingestion, vector<LoweringInput> &plans);
//! Puts the chosen plans (those of `ingestion`, in its order) in the place of the plan at `root`, which is what
//! was ingested; `above` are the operators over it. Throws when a plan has what cannot be run; `root` is then
//! lost.
void LowerCascadesPlans(duckdb::OptimizerExtensionInput &input, Planning &planning, const Ingestion &ingestion,
                        const vector<LoweringInput> &plans, unique_ptr<duckdb::LogicalOperator> &root,
                        const vector<duckdb::reference<duckdb::LogicalOperator>> &above);
//! Below an EXPLAIN that is the root of `plan`: adds the row "cascades_plan" with the chosen plans to what it
//! returns
void AddCascadesExplain(duckdb::OptimizerExtensionInput &input, unique_ptr<duckdb::LogicalOperator> &plan);
//! The searches of the last statement that was planned this way
vector<CascadesSearchResult> LastCascadesSearches(duckdb::ClientContext &context);

//! skein_cascades_last(): a row per search of the last statement that the Cascades optimizer planned
duckdb::TableFunction GetCascadesLastFunction();
#ifdef SKEIN_TESTING
//! skein_cascades_ingest(sql): the plan of a statement as case files (test/cascades/FORMAT.md), a row per search;
//! nothing is searched
duckdb::TableFunction GetCascadesIngestFunction();
#endif

} // namespace skein
