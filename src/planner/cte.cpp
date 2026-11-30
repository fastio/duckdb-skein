// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// planner-cte: a materialized CTE whose body runs once on the workers
//
// DuckDB computes a materialized CTE once and has every reference read what it holds. Cut as any other plan, the
// body of such a CTE would be a distributed scan of its own whose rows all come here, to be read by each reference.
// When the references are read by joins, set operations and aggregates with group keys, each of which the workers
// run on rows hashed by its keys, the body becomes stages of the distributed scan of those readers instead: its last
// stage writes an exchange per reference, hashed as that reader needs it, and the body still runs once. A reader
// that needs no keys (an aggregate without groups, a top-n, the side of a join every worker shares) reads what the
// task of the body on its own node wrote (FORWARD).
//
// A reference becomes a leaf (MakeCteExchangeScan) the stages above it accept as one more input they read through
// an exchange. Whether every reference then lands in one distributed scan is only known once the plan that reads
// the CTE is cut, and a cut cannot be taken back: the cuts are tried on a copy first.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "skein/errors.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/planner/plan_helpers.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

optional_idx CteLeafIndex(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return optional_idx();
	}
	return ExchangeScanCte(op.Cast<LogicalGet>());
}

bool IsCteLeaf(const LogicalOperator &op) {
	return CteLeafIndex(op).IsValid();
}

vector<idx_t> CteLeafColumns(LogicalOperator &leaf, const vector<ColumnBinding> &columns) {
	vector<idx_t> result;
	if (!IsCteLeaf(leaf)) {
		return result;
	}
	auto &get = leaf.Cast<LogicalGet>();
	auto own = get.GetColumnBindings();
	for (auto &column : columns) {
		auto position = std::find(own.begin(), own.end(), column);
		if (position == own.end()) {
			return vector<idx_t>();
		}
		auto index = get.GetColumnIds()[NumericCast<idx_t>(position - own.begin())].GetPrimaryIndex();
		if (get.returned_types[index].IsAggregateState()) {
			return vector<idx_t>();
		}
		if (std::find(result.begin(), result.end(), index) != result.end()) {
			return vector<idx_t>();
		}
		result.push_back(index);
	}
	return result;
}

bool HasCteLeaf(const LogicalOperator &op, optional_idx cte_index) {
	auto own = CteLeafIndex(op);
	if (own.IsValid() && (!cte_index.IsValid() || own.GetIndex() == cte_index.GetIndex())) {
		return true;
	}
	for (auto &child : op.children) {
		if (child && HasCteLeaf(*child, cte_index)) {
			return true;
		}
	}
	return false;
}

namespace {

//! A reference to a CTE: where it is, the operator right above it, and the first above it that is no filter or
//! projection (its reader; null at the top of the plan)
struct Reference {
	reference<unique_ptr<LogicalOperator>> slot;
	optional_ptr<LogicalOperator> parent;
	optional_ptr<LogicalOperator> reader;
};

void CollectReferences(unique_ptr<LogicalOperator> &op, idx_t cte_index, optional_ptr<LogicalOperator> parent,
                       optional_ptr<LogicalOperator> reader, vector<Reference> &result) {
	if (op->type == LogicalOperatorType::LOGICAL_CTE_REF) {
		if (op->Cast<LogicalCTERef>().cte_index.index == cte_index) {
			result.push_back(Reference {op, parent, reader});
		}
		return;
	}
	auto below = IsChainLink(*op) ? reader : optional_ptr<LogicalOperator>(op.get());
	for (auto &child : op->children) {
		CollectReferences(child, cte_index, op.get(), below, result);
	}
}

//! What a note calls `reader`, which reads a reference to the CTE: a join, a set operation, an aggregate or a
//! top-n, the last two only when it may read what the CTE wrote on its node (`forward`). Otherwise empty, and `why`
//! says what it is instead.
string ReaderName(optional_ptr<LogicalOperator> reader, bool forward, string &why) {
	if (!reader) {
		why = "a reference is what the statement returns";
		return string();
	}
	switch (reader->type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		return EnumUtil::ToString(reader->Cast<LogicalComparisonJoin>().join_type) + " join";
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_EXCEPT:
		return SetOpName(*reader);
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		if (!reader->Cast<LogicalAggregate>().groups.empty()) {
			return "aggregate";
		}
		// (without groups, each task aggregates what the CTE wrote on its node: FORWARD)
		if (!forward) {
			why = "a reader is an aggregate without groups";
			return string();
		}
		return "aggregate without groups";
	case LogicalOperatorType::LOGICAL_TOP_N:
		if (!forward) {
			why = "a reader is a top-n, which does not read it by keys";
			return string();
		}
		return "top-n";
	default:
		why = "a reader is " + reader->GetName() + ", which does not read it by keys";
		return string();
	}
}

//! The slot of the CTE leaf `op` ends in through filters and projections; null when it ends in something else
optional_ptr<unique_ptr<LogicalOperator>> ChainLeaf(unique_ptr<LogicalOperator> &op) {
	reference<unique_ptr<LogicalOperator>> slot = op;
	while (IsChainLink(*slot.get())) {
		slot = slot.get()->children[0];
	}
	return IsCteLeaf(*slot.get()) ? &slot.get() : nullptr;
}

//! The column of the CTE that `binding`, a column of `chain` (filters and projections above a CTE leaf), is: as it
//! is, or with `exact` false also through OneToOneColumn. Invalid when it is none.
optional_idx LeafColumn(LogicalOperator &chain, ColumnBinding binding, bool exact) {
	reference<LogicalOperator> op = chain;
	while (IsChainLink(op.get())) {
		if (op.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
			const auto own = op.get().GetColumnBindings();
			auto position = std::find(own.begin(), own.end(), binding);
			if (position == own.end()) {
				return optional_idx();
			}
			auto &expr = *op.get().expressions[NumericCast<idx_t>(position - own.begin())];
			optional_ptr<const BoundColumnRefExpression> column;
			if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				column = &expr.Cast<BoundColumnRefExpression>();
			} else if (!exact) {
				column = OneToOneColumn(expr);
			}
			if (!column) {
				return optional_idx();
			}
			binding = column->Binding();
		}
		// (a filter returns the bindings of its child)
		op = *op.get().children[0];
	}
	if (!IsCteLeaf(op.get())) {
		return optional_idx();
	}
	auto &get = op.get().Cast<LogicalGet>();
	const auto own = get.GetColumnBindings();
	auto position = std::find(own.begin(), own.end(), binding);
	if (position == own.end()) {
		return optional_idx();
	}
	return get.GetColumnIds()[NumericCast<idx_t>(position - own.begin())].GetPrimaryIndex();
}

//! The estimates, the runtime filters and the operators the cutter knows by address of `original` in its copy
//! `copy`, which a round trip through SerializePlan does not keep
void Annotate(LogicalOperator &original, LogicalOperator &copy,
              duckdb::unordered_map<const LogicalOperator *, LogicalOperator *> &copies) {
	if (original.type != copy.type || original.children.size() != copy.children.size()) {
		throw InternalException("a copy of the plan is not of the same shape");
	}
	copies[&original] = &copy;
	if (original.has_estimated_cardinality) {
		copy.SetEstimatedCardinality(original.estimated_cardinality);
	}
	switch (original.type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto &join = original.Cast<LogicalComparisonJoin>();
		if (join.filter_pushdown) {
			auto pushdown = make_uniq<JoinFilterPushdownInfo>();
			pushdown->join_condition = join.filter_pushdown->join_condition;
			pushdown->probe_info = join.filter_pushdown->probe_info;
			for (auto &aggregate : join.filter_pushdown->min_max_aggregates) {
				pushdown->min_max_aggregates.push_back(aggregate->Copy());
			}
			pushdown->build_side_has_filter = join.filter_pushdown->build_side_has_filter;
			copy.Cast<LogicalComparisonJoin>().filter_pushdown = std::move(pushdown);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_GET:
		copy.Cast<LogicalGet>().dynamic_filters = original.Cast<LogicalGet>().dynamic_filters;
		break;
	case LogicalOperatorType::LOGICAL_TOP_N:
		copy.Cast<LogicalTopN>().dynamic_filter = original.Cast<LogicalTopN>().dynamic_filter;
		break;
	default:
		break;
	}
	for (idx_t i = 0; i < original.children.size(); i++) {
		Annotate(*original.children[i], *copy.children[i], copies);
	}
}

//! The CTEs whose leaves are in `op`
void CollectCteLeaves(const LogicalOperator &op, vector<idx_t> &result) {
	auto index = CteLeafIndex(op);
	if (index.IsValid()) {
		result.push_back(index.GetIndex());
	}
	for (auto &child : op.children) {
		if (child) {
			CollectCteLeaves(*child, result);
		}
	}
}

//! A copy of `plan` for the cuts to be tried on, as the cutter sees `plan`
unique_ptr<LogicalOperator> CopyForTrial(ClientContext &context, LogicalOperator &plan,
                                         duckdb::unordered_map<const LogicalOperator *, LogicalOperator *> &copies) {
	auto copy = DeserializePlan(context, SerializePlan(plan), true);
	Annotate(plan, *copy, copies);
	// (a copy of a scan of files is bound again and has lost its mark)
	MarkFileScans(context, *copy, nullptr);
	return copy;
}

//! The joins a gate's trial knows by their filter pushdown (FilterTrial), in a copy of the plan a CTE's cuts are
//! tried on: the copy has a pushdown of its own for each. Without them the gate would not see whether the filters
//! of such a join reach its scan once the CTE is in stages.
class FilterTrialCopies {
public:
	explicit FilterTrialCopies(optional_ptr<FilterTrial> trial_p) : trial(trial_p) {
		if (trial) {
			before = *trial;
		}
	}

	//! Has the trial know the joins of the copy as it knows those of the plan they are copies of (`copies`)
	void Add(const duckdb::unordered_map<const LogicalOperator *, LogicalOperator *> &copies) {
		if (!trial) {
			return;
		}
		for (auto &entry : copies) {
			if (entry.first->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
				continue;
			}
			auto original = entry.first->Cast<LogicalComparisonJoin>().filter_pushdown.get();
			auto copy = entry.second->Cast<LogicalComparisonJoin>().filter_pushdown.get();
			auto tag = original ? trial->joins.find(original) : trial->joins.end();
			if (!copy || tag == trial->joins.end()) {
				continue;
			}
			trial->joins[copy] = tag->second;
			if (trial->copies.count(original)) {
				trial->copies.insert(copy);
			}
			originals.push_back(original);
		}
	}

	//! The copy is not taken: the trial is as it was before, what the cuts of the copy did to it undone
	void Drop() {
		if (trial) {
			*trial = std::move(before);
		}
	}

	//! The copy takes the place of the plan, whose joins go
	void Adopt() {
		if (!trial) {
			return;
		}
		for (auto original : originals) {
			trial->joins.erase(original);
			trial->copies.erase(original);
		}
	}

private:
	optional_ptr<FilterTrial> trial;
	FilterTrial before;
	//! The pushdowns of the plan whose joins have copies the trial knows
	vector<const JoinFilterPushdownInfo *> originals;
};

} // namespace

idx_t Cutter::PlaceCte(CteCut &cut, StageBuild &build) {
	auto found = build.cte_roots.find(cut.cte_index);
	if (found != build.cte_roots.end()) {
		return found->second;
	}
	if (cut.Placed()) {
		throw CutRefusedException("CTE %s: it is read by more than one distributed scan", cut.name);
	}
	auto &plan = build.Keep(std::move(cut.body));
	auto cut_ptr = &cut;
	build.undo.push_back([cut_ptr, &plan]() { cut_ptr->body = std::move(plan); });
	PlanStage stage;
	PlaceStage(plan, plan, stage, build);
	SealStage(*plan, stage);
	const auto root = AddStage(build.scan, std::move(stage));
	build.cte_roots[cut.cte_index] = root;
	return root;
}

idx_t Cutter::PlaceCteRead(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &leaf, StageBuild &build,
                           HashKeys keys, ExchangeKind kind) {
	const auto cte_index = CteLeafIndex(*leaf);
	D_ASSERT(cte_index.IsValid());
	auto entry = ctes.find(cte_index.GetIndex());
	// (CutCte registers a CTE before it puts a leaf of it in the plan, and a trial's leaves come with its CTEs)
	if (entry == ctes.end()) {
		throw InternalException("a stage reads a CTE that is not cut into stages");
	}
	auto &cut = *entry->second;
	const auto producer = PlaceCte(cut, build);
	leaf->ResolveOperatorTypes();
	const auto bindings = leaf->GetColumnBindings();
	const auto types = leaf->types;
	const bool has_cardinality = leaf->has_estimated_cardinality;
	const idx_t cardinality = leaf->estimated_cardinality;
	const auto index =
	    AddExchange(build.scan, producer, INITIATOR_STAGE, kind, std::move(keys.columns), std::move(keys.names));
	// The stage reads the CTE as the reference returned it, the states of an aggregate restored
	const auto reader_index = input.optimizer.binder.GenerateTableIndex();
	unique_ptr<LogicalOperator> reader = MakeExchangeScan(index, StateLayouts(types), reader_index);
	auto restorer = StateRestorer(types, reader_index, false);
	if (restorer) {
		if (has_cardinality) {
			reader->SetEstimatedCardinality(cardinality);
		}
		restorer->children.push_back(std::move(reader));
		reader = std::move(restorer);
	}
	if (has_cardinality) {
		reader->SetEstimatedCardinality(cardinality);
	}
	reader->ResolveOperatorTypes();
	const auto reader_bindings = reader->GetColumnBindings();
	D_ASSERT(reader_bindings.size() == bindings.size());
	auto &original = build.Keep(std::move(leaf));
	leaf = std::move(reader);
	build.undo.push_back([&leaf, &original]() { leaf = std::move(original); });
	build.Rebind(root, bindings, reader_bindings);
	return index;
}

optional_idx Cutter::PlaceCteInput(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &child,
                                   const vector<idx_t> &columns, StageBuild &build) {
	auto leaf = ChainLeaf(child);
	if (!leaf) {
		return optional_idx();
	}
	child->ResolveOperatorTypes();
	const auto bindings = child->GetColumnBindings();
	auto &cut = *ctes.at(CteLeafIndex(**leaf).GetIndex());
	// (each reader hashes its keys as they are: the other inputs it reads hash theirs, of the same types)
	HashKeys keys;
	for (auto column : columns) {
		if (column >= bindings.size()) {
			return optional_idx();
		}
		auto cte_column = LeafColumn(*child, bindings[column], true);
		if (!cte_column.IsValid() || cut.types[cte_column.GetIndex()] != child->types[column]) {
			return optional_idx();
		}
		keys.columns.push_back(cte_column.GetIndex());
		keys.names.push_back(cut.names[cte_column.GetIndex()]);
	}
	const auto kind = keys.columns.empty() ? ExchangeKind::GATHER : ExchangeKind::HASH;
	return PlaceCteRead(root, *leaf, build, std::move(keys), kind);
}

vector<idx_t> Cutter::CteGroupColumns(LogicalAggregate &aggr, vector<idx_t> *groups) {
	vector<idx_t> result;
	if (aggr.groups.empty() || aggr.children.size() != 1 || !aggr.grouping_functions.empty() ||
	    aggr.grouping_sets.size() > 1 ||
	    (aggr.grouping_sets.size() == 1 && aggr.grouping_sets[0].size() != aggr.groups.size())) {
		return result;
	}
	auto leaf = ChainLeaf(aggr.children[0]);
	if (!leaf) {
		return result;
	}
	auto &types = (*leaf)->Cast<LogicalGet>().returned_types;
	// (rows whose groups are equal have these columns equal: one task gets all of them)
	for (idx_t g = 0; g < aggr.groups.size(); g++) {
		auto &group = *aggr.groups[g];
		if (group.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			continue;
		}
		auto column = LeafColumn(*aggr.children[0], group.Cast<BoundColumnRefExpression>().Binding(), false);
		if (!column.IsValid() || types[column.GetIndex()].IsAggregateState() ||
		    std::find(result.begin(), result.end(), column.GetIndex()) != result.end()) {
			continue;
		}
		result.push_back(column.GetIndex());
		if (groups) {
			groups->push_back(g);
		}
	}
	return result;
}

bool Cutter::TryCutCte(unique_ptr<LogicalOperator> &op) {
	auto &cte = op->Cast<LogicalMaterializedCTE>();
	if (!stage_graph || !stage_graph_cte || !shuffle_join || op->children.size() != 2 ||
	    !ReadsDistributed(*cte.children[0])) {
		return false;
	}
	const auto name = cte.ctename.GetIdentifierName();
	auto refuse = [&](const string &why) {
		Note("no-cte", name + ": " + why);
		return false;
	};
	vector<Reference> references;
	CollectReferences(cte.children[1], cte.table_index.index, nullptr, nullptr, references);
	if (references.empty()) {
		return false;
	}
	vector<string> readers;
	for (auto &reference : references) {
		string why;
		auto reader = ReaderName(reference.reader, forward_exchange, why);
		if (reader.empty()) {
			return refuse(why);
		}
		readers.push_back(std::move(reader));
	}
	auto &body = *cte.children[0];
	string why;
	if (!IsStageSide(body, why)) {
		return refuse("its body: " + why);
	}
	if (!WorkersCanEvaluateTree(body, false, true, why)) {
		return refuse("its body: " + why);
	}
	if (HasParameter(body)) {
		return refuse("its body refers to a prepared statement parameter");
	}
	// The cuts are tried on a copy of the CTE, and of the bodies of the CTEs it reads, as this cutter has them. When
	// they hold, the copy as cut is what the plan has from then on, and the trial's state is this cutter's: the
	// plan is not cut a second time, which could go otherwise.
	string failed;
	duckdb::unordered_map<const LogicalOperator *, LogicalOperator *> copies;
	unique_ptr<LogicalOperator> copy;
	unique_ptr<Cutter> trial_cutter;
	FilterTrialCopies filter_copies(filter_trial);
	try {
		copy = CopyForTrial(context, *op, copies);
		trial_cutter = make_uniq<Cutter>(input);
		auto &trial = *trial_cutter;
		trial.stage_graph = stage_graph;
		trial.shuffle_alternative = shuffle_alternative;
		trial.filter_trial = filter_trial;
		trial.scan_file_bytes = scan_file_bytes;
		// The CTEs the trial can place: those it reads, and those their bodies read, which are placed with them. The
		// others are no business of the trial: they stay this cutter's as they are (AdoptTrial).
		vector<idx_t> reached;
		CollectCteLeaves(*op, reached);
		while (!reached.empty()) {
			const auto index = reached.back();
			reached.pop_back();
			auto entry = ctes.find(index);
			if (entry == ctes.end() || trial.ctes.count(index)) {
				continue;
			}
			auto &cut = *entry->second;
			auto cut_copy = make_uniq<CteCut>();
			cut_copy->cte_index = cut.cte_index;
			cut_copy->name = cut.name;
			cut_copy->types = cut.types;
			cut_copy->names = cut.names;
			if (cut.body) {
				cut_copy->body = CopyForTrial(context, *cut.body, copies);
				CollectCteLeaves(*cut.body, reached);
			}
			trial.ctes.emplace(index, std::move(cut_copy));
		}
		auto mapped = [&](const LogicalOperator *original) -> LogicalOperator * {
			auto found = copies.find(original);
			return found == copies.end() ? nullptr : found->second;
		};
		trial.order_top = order_top ? mapped(order_top.get()) : nullptr;
		for (auto &bound : rank_bounds) {
			auto window = mapped(bound.first);
			if (window) {
				trial.rank_bounds.emplace(&window->Cast<LogicalWindow>(), bound.second);
			}
		}
		for (auto join : union_broadcast_joins) {
			auto copied = mapped(join);
			if (copied) {
				trial.union_broadcast_joins.insert(copied);
			}
		}
		filter_copies.Add(copies);
		failed = trial.CutCte(copy);
		scan_file_bytes = trial.scan_file_bytes;
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		filter_copies.Drop();
		return refuse("its cuts cannot be tried on a copy of the plan: " + ErrorData(ex).RawMessage());
	}
	if (!failed.empty()) {
		filter_copies.Drop();
		return refuse(failed);
	}
	filter_copies.Adopt();
	AdoptTrial(*trial_cutter, copies);
	op = std::move(copy);
	Note("cte", name + ": read by " + StringUtil::Join(readers, ", "));
	return true;
}

void Cutter::AdoptTrial(Cutter &trial, const duckdb::unordered_map<const LogicalOperator *, LogicalOperator *> &copies) {
	// What the trial saw of the operators this cutter knows by address is its own now: those of the copy
	auto copied = [&](const LogicalOperator *original) {
		return copies.find(original) != copies.end();
	};
	if (order_top && copied(order_top.get())) {
		order_top = trial.order_top;
	}
	for (auto bound = rank_bounds.begin(); bound != rank_bounds.end();) {
		bound = copied(bound->first) ? rank_bounds.erase(bound) : std::next(bound);
	}
	for (auto &bound : trial.rank_bounds) {
		rank_bounds.insert(bound);
	}
	for (auto join = union_broadcast_joins.begin(); join != union_broadcast_joins.end();) {
		join = copied(*join) ? union_broadcast_joins.erase(join) : std::next(join);
	}
	for (auto join : trial.union_broadcast_joins) {
		union_broadcast_joins.insert(join);
	}
	// (the trial had copies of the CTEs it could place, and placed those of them it read; the others are as they were)
	for (auto &entry : trial.ctes) {
		ctes[entry.first] = std::move(entry.second);
	}
	for (auto &replacement : trial.replacer.replacement_bindings) {
		replacer.replacement_bindings.push_back(replacement);
	}
	cuts += trial.cuts;
	for (auto &note : trial.notes) {
		notes.push_back(std::move(note));
	}
	for (auto scan : trial.extended_scans) {
		extended_scans.insert(scan);
	}
}

string Cutter::CutCte(unique_ptr<LogicalOperator> &op) {
	auto &cte = op->Cast<LogicalMaterializedCTE>();
	const auto cte_index = cte.table_index.index;
	auto cut = make_uniq<CteCut>();
	cut->cte_index = cte_index;
	cut->name = cte.ctename.GetIdentifierName();
	vector<Reference> references;
	CollectReferences(cte.children[1], cte_index, nullptr, nullptr, references);
	if (references.empty()) {
		return "nothing reads it";
	}
	auto &first = references[0].slot.get()->Cast<LogicalCTERef>();
	cut->types = first.chunk_types;
	for (auto &column : first.bound_columns) {
		cut->names.push_back(column.GetIdentifierName());
	}
	cte.children[0]->ResolveOperatorTypes();
	const auto body_bindings = cte.children[0]->GetColumnBindings();
	if (cte.children[0]->types != cut->types || body_bindings.size() != cut->types.size()) {
		return "its body returns other columns than a reference does";
	}

	// What every reader keeps of the CTE, when each has a filter right above its reference, is all the body has to
	// return: the OR of those filters goes on top of it. The readers still filter.
	vector<unique_ptr<Expression>> kept;
	for (auto &reference : references) {
		auto &ref = reference.slot.get()->Cast<LogicalCTERef>();
		if (!reference.parent || reference.parent->type != LogicalOperatorType::LOGICAL_FILTER) {
			kept.clear();
			break;
		}
		auto filter = make_uniq<LogicalFilter>();
		bool usable = true;
		for (auto &expr : reference.parent->expressions) {
			if (expr->IsVolatile() || IsRuntimeFilter(*expr)) {
				usable = false;
				break;
			}
			filter->expressions.push_back(expr->Copy());
		}
		const auto ref_bindings = ref.GetColumnBindings();
		LogicalOperatorVisitor::EnumerateExpressions(*filter, [&](unique_ptr<Expression> *expr) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    **expr, [&](const BoundColumnRefExpression &column) {
				    usable = usable && std::find(ref_bindings.begin(), ref_bindings.end(), column.Binding()) !=
				                           ref_bindings.end();
			    });
		});
		if (!usable || filter->expressions.empty() || HasParameter(*filter)) {
			kept.clear();
			break;
		}
		ColumnBindingReplacer to_body;
		to_body.AddReplacements(ref_bindings, body_bindings);
		to_body.VisitOperator(*filter);
		kept.push_back(
		    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(filter->expressions)));
	}
	auto body = std::move(cte.children[0]);
	if (!kept.empty()) {
		auto condition = BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_OR, std::move(kept));
		auto filter = make_uniq<LogicalFilter>(std::move(condition));
		if (body->has_estimated_cardinality) {
			filter->SetEstimatedCardinality(body->estimated_cardinality);
		}
		filter->children.push_back(std::move(body));
		filter->ResolveOperatorTypes();
		body = std::move(filter);
	}
	cut->body = std::move(body);

	for (auto &reference : references) {
		auto &slot = reference.slot.get();
		auto &ref = slot->Cast<LogicalCTERef>();
		vector<LogicalType> types = ref.chunk_types;
		const bool has_cardinality = ref.has_estimated_cardinality;
		const idx_t cardinality = ref.estimated_cardinality;
		auto leaf = MakeCteExchangeScan(cte_index, std::move(types), ref.table_index);
		if (has_cardinality) {
			leaf->SetEstimatedCardinality(cardinality);
		}
		slot = std::move(leaf);
	}
	ctes[cte_index] = std::move(cut);
	op = std::move(cte.children[1]);
	Visit(op);
	// (looked up again: a CTE inside that was adopted from a trial brought its copies of the CTEs, this one among
	// them)
	auto registered = ctes.find(cte_index);
	if (HasCteLeaf(*op, cte_index)) {
		string why = "a reader stays on this node";
		for (auto &note : notes) {
			if (StringUtil::StartsWith(note.kind, "no-") && !IsSoftNote(note.kind)) {
				why += " (" + note.kind + (note.detail.empty() ? "" : ": " + note.detail) + ")";
				break;
			}
		}
		return why;
	}
	if (registered == ctes.end() || !registered->second->Placed()) {
		return "no stage reads it";
	}
	return string();
}

} // namespace skein
