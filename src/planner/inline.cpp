// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// planner-inline: a scan that aggregates share
//
// DuckDB computes DISTINCT aggregates next to other aggregates (count(DISTINCT a), sum(b)) from one materialized
// copy of their input: a CTE that holds the scan, and one aggregate per DISTINCT argument plus one for the rest
// that read it, joined on the groups. Cut as it is, the workers would only scan and every row would come here.
// With the scan in place of each reference every one of those aggregates runs on the workers.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"
#include "skein/errors.hpp"
#include "skein/settings.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/optimizer/column_lifetime_analyzer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/remove_unused_columns.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_operator_deep_copy.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace skein {

using namespace duckdb;

namespace {

bool InliningEnabled(ClientContext &context) {
	return BoolSetting(context, "skein_inline_shared_scans", DEFAULT_INLINE_SHARED_SCANS);
}

//! A second scan must return what the first one did
bool IsDeterministic(LogicalOperator &chain) {
	bool deterministic = true;
	LogicalOperatorVisitor::EnumerateExpressions(
	    chain, [&](unique_ptr<Expression> *expr) { deterministic = deterministic && !(*expr)->IsVolatile(); });
	for (auto &child : chain.children) {
		deterministic = deterministic && IsDeterministic(*child);
	}
	return deterministic;
}

//! Counts the references to the CTE below `op`. `all_aggregated` turns false when one of them is not read by an
//! aggregate through filters and projections only: its rows would have to come here, once per reference.
idx_t CountReferences(const LogicalOperator &op, TableIndex cte_index, bool aggregated, bool &all_aggregated) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		if (op.Cast<LogicalCTERef>().cte_index != cte_index) {
			return 0;
		}
		all_aggregated = all_aggregated && aggregated;
		return 1;
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		aggregated = true;
		break;
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		break;
	default:
		aggregated = false;
		break;
	}
	idx_t count = 0;
	for (auto &child : op.children) {
		count += CountReferences(*child, cte_index, aggregated, all_aggregated);
	}
	return count;
}

void CollectReferences(unique_ptr<LogicalOperator> &op, TableIndex cte_index,
                       vector<reference<unique_ptr<LogicalOperator>>> &references) {
	if (op->type == LogicalOperatorType::LOGICAL_CTE_REF) {
		if (op->Cast<LogicalCTERef>().cte_index == cte_index) {
			references.push_back(op);
		}
		return;
	}
	for (auto &child : op->children) {
		CollectReferences(child, cte_index, references);
	}
}

//! Puts a copy of the CTE's definition in place of every reference to it and returns what read the CTE. The copies
//! are made first: `cte` is unchanged when one cannot be made (the exception is the caller's).
unique_ptr<LogicalOperator> Inline(Binder &binder, unique_ptr<LogicalOperator> &cte) {
	auto cte_index = cte->Cast<LogicalMaterializedCTE>().table_index;
	vector<reference<unique_ptr<LogicalOperator>>> references;
	CollectReferences(cte->children[1], cte_index, references);
	vector<unique_ptr<LogicalOperator>> copies;
	for (idx_t i = 0; i < references.size(); i++) {
		LogicalOperatorDeepCopy deep_copy(binder, nullptr);
		copies.push_back(deep_copy.DeepCopy(cte->children[0]));
	}
	for (idx_t i = 0; i < references.size(); i++) {
		auto &reference = references[i].get();
		auto table_index = reference->Cast<LogicalCTERef>().table_index;
		reference = LogicalProjection::CreateIdentity(table_index, std::move(copies[i]));
	}
	return std::move(cte->children[1]);
}

struct Inliner {
	OptimizerExtensionInput &input;
	vector<CutNote> &notes;
	idx_t inlined = 0;

	void Note(const string &kind, const string &detail) {
		CutNote note;
		note.kind = kind;
		note.detail = detail;
		notes.push_back(std::move(note));
	}
	void Visit(unique_ptr<LogicalOperator> &op);
	void TryInline(unique_ptr<LogicalOperator> &op);
};

void Inliner::Visit(unique_ptr<LogicalOperator> &op) {
	for (auto &child : op->children) {
		Visit(child);
	}
	if (op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		TryInline(op);
	}
}

void Inliner::TryInline(unique_ptr<LogicalOperator> &op) {
	auto &cte = op->Cast<LogicalMaterializedCTE>();
	if (cte.materialize == CTEMaterialize::CTE_MATERIALIZE_ALWAYS || !IsScanChain(*cte.children[0])) {
		return;
	}
	bool all_aggregated = true;
	auto references = CountReferences(*cte.children[1], cte.table_index, false, all_aggregated);
	if (references == 0 || !all_aggregated) {
		return;
	}
	if (!IsDeterministic(*cte.children[0])) {
		Note("no-inline", "the scan aggregates share is not deterministic: it is read once, here");
		return;
	}
	// Worth it only when the workers then aggregate every copy of the scan: tried on a copy of the plan, since a
	// cut cannot be taken back.
	try {
		auto copy = op->Copy(input.context);
		auto trial_plan = Inline(input.optimizer.binder, copy);
		// (a copy of a scan of files is bound again and has lost its mark)
		MarkFileScans(input.context, *trial_plan, nullptr);
		Cutter trial(input);
		trial.Visit(trial_plan);
		for (auto &note : trial.notes) {
			// (a soft note only says how an aggregate the workers run is finished)
			if (note.kind == "scan" || (StringUtil::StartsWith(note.kind, "no-") && !IsSoftNote(note.kind))) {
				Note("no-inline", "the workers could not aggregate every copy of the scan aggregates share (" +
				                      note.kind + (note.detail.empty() ? "" : ": " + note.detail) + ")");
				return;
			}
		}
		if (trial.cuts != references) {
			return;
		}
		auto inlined = Inline(input.optimizer.binder, op);
		op = std::move(inlined);
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		Note("no-inline", "the scan aggregates share cannot be copied: " + ErrorData(ex).RawMessage());
		return;
	}
	inlined++;
	Note("inline", StringUtil::Format("%llu aggregates read the scan they shared, each on the workers", references));
}

void ClearProjectionMaps(LogicalOperator &op) {
	for (idx_t i = 0; i < op.children.size(); i++) {
		if (auto projection_map = LogicalOperatorVisitor::GetProjectionMap(op, i)) {
			projection_map->clear();
		}
		ClearProjectionMaps(*op.children[i]);
	}
}

} // namespace

void InlineSharedScans(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan, vector<CutNote> &notes) {
	if (!InliningEnabled(input.context)) {
		return;
	}
	Inliner inliner {input, notes};
	inliner.Visit(plan);
	if (inliner.inlined == 0) {
		return;
	}
	// The shared scan read the columns of all the aggregates; each copy needs those of its own only. As the
	// optimizer does when it prunes columns a second time.
	ClearProjectionMaps(*plan);
	RemoveUnusedColumns unused(input.optimizer);
	unused.VisitOperator(plan);
	ColumnLifetimeAnalyzer column_lifetime(input.optimizer, *plan, true);
	column_lifetime.VisitOperator(*plan);
}

} // namespace skein
