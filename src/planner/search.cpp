// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_explain.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/parser/parsed_data/sample_options.hpp"
#include "duckdb/storage/table/row_group_order_options.hpp"
#include "skein/cascades/replay.hpp"
#include "skein/cascades/rule.hpp"
#include "skein/errors.hpp"
#include "skein/exec/bloom.hpp"
#include "skein/planner/cascades.hpp"
#include "skein/planner/copy.hpp"
#include "skein/planner/planning.hpp"
#include "skein/planner/scans.hpp"
#include "skein/planner/plan_helpers.hpp"
#include "skein/settings.hpp"
#include "skein/split/file_scan.hpp"

#include <chrono>
#include <mutex>

namespace skein {

using namespace duckdb; // NOLINT

namespace {

//! A search that is kept after its statement: the memo is printed only when it is asked for
struct KeptSearch {
	CascadesSearchResult result;
	cascades::TableStatisticsHints hints;
	unique_ptr<cascades::StatisticsDerivation> derivation;
	unique_ptr<cascades::Optimizer> optimizer;
	cascades::PlanNodePtr plan;
	//! Of the body of a CTE whose `plan` leaves its rows on the nodes: the plan with them on one node, and its text
	cascades::PlanNodePtr single_plan;
	string single_text;
	const char *search_error = nullptr;
	//! The hints the ingestion of the statement reads
	shared_ptr<cascades::TableStatisticsHints> ingestion_hints;
};

struct CascadesSessionState : public ClientContextState {
	static constexpr const char *KEY = "skein_cascades";

	std::mutex lock;
	vector<shared_ptr<KeptSearch>> last;
	//! skein_cascades_ingest plans its statement: the plans are ingested and written as case files, not searched
	bool ingest_only = false;
};

shared_ptr<CascadesSessionState> SessionState(ClientContext &context) {
	return context.registered_state->GetOrCreate<CascadesSessionState>(CascadesSessionState::KEY);
}

//! Where the plan of the statement starts: below what explains it or writes its rows somewhere, which are `above`
unique_ptr<LogicalOperator> &PlannedRoot(unique_ptr<LogicalOperator> &root, vector<reference<LogicalOperator>> &above) {
	reference<unique_ptr<LogicalOperator>> slot(root);
	while (slot.get()->children.size() == 1) {
		switch (slot.get()->type) {
		case LogicalOperatorType::LOGICAL_EXPLAIN:
		case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
		case LogicalOperatorType::LOGICAL_INSERT:
		case LogicalOperatorType::LOGICAL_CREATE_TABLE:
		case LogicalOperatorType::LOGICAL_UPDATE:
		case LogicalOperatorType::LOGICAL_DELETE:
		case LogicalOperatorType::LOGICAL_MERGE_INTO:
		case LogicalOperatorType::LOGICAL_PREPARE:
		case LogicalOperatorType::LOGICAL_EXECUTE:
		case LogicalOperatorType::LOGICAL_EXPORT:
			above.push_back(*slot.get());
			slot = slot.get()->children[0];
			continue;
		default:
			break;
		}
		break;
	}
	return slot.get();
}

//! A statement that reads rows, not one that only sets or creates something
bool HasPlan(const LogicalOperator &op) {
	if (!op.children.empty()) {
		return true;
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
	case LogicalOperatorType::LOGICAL_CTE_REF:
		return true;
	default:
		return false;
	}
}

cascades::OptimizerContext SearchContext(ClientContext &context, idx_t node_count) {
	cascades::OptimizerContext result;
	result.cluster_node_count = node_count;
	result.passthrough_at_required_count = true;
	// The coefficients are the defaults of CostConfig. They were timed on TPC-H and TPC-DS at scale 10 on
	// three nodes (test/bench/cost_calibration.py, test/bench/results/cost_calibration_sf10.tsv): an exchange at
	// 3000 sequential rows, about 100 KB of reading, ran both faster than at the 262144 this had before, and no
	// other coefficient had a value that was better on both.
	auto cost_config = StringSetting(context, "skein_cascades_cost_config", string());
	if (!cost_config.empty()) {
		result.cost_config = cascades::ParseCostConfig(cost_config, result.cost_config);
	}
	// What skein has not: storage that only some nodes see, results in bucket order
	result.distributed_plan_execute_locally = false;
	result.distributed_aggregation_memory_efficient = false;
	result.exact_rows_before_limit = false;
	result.distributed_plan_force_shuffle_aggregation = BoolSetting(context, "skein_force_shuffle_aggregation", false);
	result.distributed_plan_partial_aggregation_before_shuffle =
	    BoolSetting(context, "skein_partial_aggregation_before_shuffle", true);
	result.cascades_aggregation_pushdown = BoolSetting(context, "skein_aggregation_pushdown", true);
	result.broadcast_row_limit =
	    static_cast<double>(UBigIntSetting(context, "skein_broadcast_row_limit", DEFAULT_BROADCAST_ROW_LIMIT));
	// A join's keys filter the scan of its probe side when the filters are on and the stage of the scan waits for
	// them; they are collected as a bloom filter of so many bits a row, up to a size
	if (BoolSetting(context, "skein_runtime_filter_cost", false) &&
	    BoolSetting(context, "skein_runtime_filters", true) &&
	    UBigIntSetting(context, "skein_runtime_filter_wait_ms", DEFAULT_RUNTIME_FILTER_WAIT_MS) > 0) {
		result.runtime_filter_cost = true;
		const auto bloom_bytes =
		    UBigIntSetting(context, "skein_runtime_filter_bloom_max_bytes", DEFAULT_RUNTIME_FILTER_BLOOM_MAX_BYTES);
		result.runtime_filter_max_build_rows = static_cast<double>(bloom_bytes) * 8 / SkeinBloom::BITS_PER_KEY;
		const auto max_build_rows =
		    UBigIntSetting(context, "skein_runtime_filter_max_build_rows", DEFAULT_RUNTIME_FILTER_MAX_BUILD_ROWS);
		if (max_build_rows > 0) {
			result.runtime_filter_max_build_rows =
			    MinValue<double>(result.runtime_filter_max_build_rows, static_cast<double>(max_build_rows));
		}
		// (0 would mean any size)
		result.runtime_filter_max_build_rows = MaxValue<double>(result.runtime_filter_max_build_rows, 1);
	}
	return result;
}

//! The statistics that ingestion has: those of the leaves, and of the filters what DuckDB expects them to keep
//! What the search of the body of a CTE found that it returns
struct CteResult {
	cascades::ExpressionStatistics statistics;
	//! Its columns, in the order its readers have them
	cascades::Header header;
};

void SetIngestedStatistics(cascades::Memo &memo, const Ingestion &ingestion, cascades::StatisticsDerivation &derivation,
                           const unordered_map<idx_t, CteResult> &cte_rows) {
	for (cascades::GroupId group_id = 0; group_id < memo.GetGroupCount(); group_id++) {
		auto group = memo.GetGroup(group_id);
		auto &step = *group->logical_expressions.front()->GetStep();
		auto statistics = ingestion.LeafStatistics(step.origin);
		if (!statistics) {
			continue;
		}
		group->statistics = *statistics;
		// A reader of a CTE returns the rows of its body, which was searched before
		auto reader = ingestion.cte_readers.find(step.origin);
		if (reader != ingestion.cte_readers.end()) {
			auto body = cte_rows.find(reader->second);
			if (body != cte_rows.end()) {
				auto &returned = body->second.statistics;
				group->statistics->estimated_row_count = returned.estimated_row_count;
				group->statistics->max_row_count = returned.estimated_row_count;
				// The columns by position: what is known of the distinct values of each, so that a join of the
				// reader is not expected to return every pair of rows
				auto &header = body->second.header;
				for (idx_t i = 0; i < header.size() && i < step.output_header.size(); i++) {
					auto column = returned.column_statistics.find(header[i].name);
					if (column != returned.column_statistics.end() && column->second.num_distinct_values != 0) {
						group->statistics->column_statistics[step.output_header[i].name].num_distinct_values =
						    column->second.num_distinct_values;
					}
				}
			}
		}
	}
	// The filters from the bottom up (an input has a larger id than what reads it): the statistics of a filter
	// are derived from those of its input, with the rows DuckDB expects it to keep in place of the
	// default selectivities. A group that has statistics is not derived again, so the columns are set here too.
	for (cascades::GroupId group_id = memo.GetGroupCount(); group_id-- > 0;) {
		auto group = memo.GetGroup(group_id);
		auto &expression = *group->logical_expressions.front();
		auto &step = *expression.GetStep();
		if (step.kind != cascades::StepKind::FILTER || group->statistics.HasValue()) {
			continue;
		}
		auto selectivity = ingestion.filter_selectivity.find(step.origin);
		if (selectivity == ingestion.filter_selectivity.end()) {
			continue;
		}
		const auto input_group = expression.inputs.front().group_id;
		derivation.DeriveStatistics(memo, input_group);
		auto &input_statistics = *memo.GetGroup(input_group)->statistics;
		auto statistics = derivation.DeriveFilterStatistics(step, input_statistics);
		statistics.estimated_row_count = input_statistics.estimated_row_count * selectivity->second;
		statistics.min_row_count = 0;
		// The distinct values of the columns are those of the input, at most the rows that are kept: not what the
		// derivation left of them, which bounds them by the rows of its own selectivity (less than one row for a
		// filter of several conditions, and a column without distinct values joins as if every pair of rows matched)
		const auto rows = MaxValue<uint64_t>(cascades::ToUInt64Saturating(statistics.estimated_row_count), 1);
		const auto passed = derivation.DeriveExpressionStatistics(step, input_statistics);
		for (auto &column : statistics.column_statistics) {
			auto unbounded = passed.column_statistics.find(column.first);
			if (unbounded != passed.column_statistics.end()) {
				column.second.num_distinct_values = unbounded->second.num_distinct_values;
			}
			column.second.num_distinct_values = MinValue<uint64_t>(column.second.num_distinct_values, rows);
		}
		group->statistics = std::move(statistics);
	}
}

//! What a statement that is searched again is searched with
struct SearchLimits {
	//! No exchange above what only this node can run
	bool pin_initiator_leaves = false;
	//! Why
	string why;
	//! The CTEs, by index, whose rows come to this node whatever reads them
	std::unordered_set<idx_t> local_ctes;
};

//! Whether the chosen plan below `node` has what only this node can run
bool HasInitiatorOnly(const cascades::PlanNode &node, const Ingestion &ingestion) {
	auto origin = ingestion.FindOperator(node.step->origin);
	if (origin && origin->initiator_only) {
		return true;
	}
	for (auto &child : node.children) {
		if (HasInitiatorOnly(*child, ingestion)) {
			return true;
		}
	}
	return false;
}

//! Where the body of a CTE with the chosen plan `plan` leaves its rows when they are not brought to this node:
//! what is below the gather at its root. No node when they have to come here: the gather keeps an order, or the
//! body has what only this node runs.
CtePlace CtePlaceOf(const cascades::PlanNode &plan, const cascades::Memo &memo, const Ingestion &ingestion) {
	CtePlace result;
	if (HasInitiatorOnly(plan, ingestion)) {
		return result;
	}
	reference<const cascades::PlanNode> top(plan);
	while (top.get().step->kind == cascades::StepKind::EXCHANGE) {
		if (top.get().step->exchange.maintains_sort || top.get().children.size() != 1) {
			return result;
		}
		top = *top.get().children[0];
	}
	// (plan extraction adds nodes without an expression: the one below has the properties)
	reference<const cascades::PlanNode> with_properties(top);
	while (with_properties.get().group_id == cascades::INVALID_GROUP_ID) {
		if (with_properties.get().children.size() != 1) {
			return result;
		}
		with_properties = *with_properties.get().children[0];
	}
	auto group = memo.GetGroup(with_properties.get().group_id);
	if (with_properties.get().physical_index >= group->physical_expressions.size()) {
		return result;
	}
	auto &distribution = group->physical_expressions[with_properties.get().physical_index]->properties.distribution;
	result.node_count = distribution.is_replicated ? 1 : distribution.node_count;
	if (result.node_count < 2) {
		return result;
	}
	// The columns the rows are spread by: those of the first step that says so, below the steps that only compute
	// columns or drop rows, which promise nothing they were not asked for. As those steps name them from there up.
	vector<reference<const cascades::Step>> above;
	reference<const cascades::PlanNode> spread(top);
	cascades::DistributionColumns columns;
	cascades::Names hash_types;
	while (true) {
		auto &node = spread.get();
		if (node.group_id != cascades::INVALID_GROUP_ID) {
			auto of_node = memo.GetGroup(node.group_id);
			if (node.physical_index >= of_node->physical_expressions.size()) {
				return result;
			}
			auto &found = of_node->physical_expressions[node.physical_index]->properties.distribution;
			if (!found.columns.empty()) {
				for (auto &hash_type : found.hash_type_names) {
					// (the buckets of a table's files: nothing its readers could ask an exchange for)
					if (StringUtil::StartsWith(hash_type, "iceberg_")) {
						return result;
					}
				}
				columns = found.columns;
				hash_types = found.hash_type_names;
				break;
			}
			if (node.step->kind != cascades::StepKind::EXPRESSION && node.step->kind != cascades::StepKind::FILTER) {
				return result;
			}
			above.push_back(*node.step);
		}
		if (node.children.size() != 1) {
			return result;
		}
		spread = *node.children[0];
	}
	for (idx_t i = above.size(); i-- > 0;) {
		auto &step = above[i].get();
		for (auto &names : columns) {
			cascades::NameSet renamed;
			for (auto &column : step.output_header) {
				string input_name;
				switch (cascades::ClassifyOutputName(step.expression.dag, column.name, input_name)) {
				case cascades::TranslatedName::TRACED:
					break;
				case cascades::TranslatedName::PASSTHROUGH:
					input_name = column.name;
					break;
				default:
					continue;
				}
				if (names.count(input_name)) {
					renamed.insert(column.name);
				}
			}
			if (renamed.empty()) {
				return result;
			}
			names = std::move(renamed);
		}
	}
	// As positions of what the body returns: all of them, or none
	auto &header = plan.step->output_header;
	for (auto &names : columns) {
		optional_idx position;
		for (idx_t i = 0; i < header.size() && !position.IsValid(); i++) {
			if (names.count(header[i].name)) {
				position = i;
			}
		}
		if (!position.IsValid()) {
			result.keys.clear();
			return result;
		}
		result.keys.push_back(position.GetIndex());
	}
	result.hash_types = hash_types;
	return result;
}

vector<shared_ptr<KeptSearch>> RunSearches(OptimizerExtensionInput &input, LogicalOperator &root, Planning &planning,
                                           bool ingest_only, unique_ptr<Ingestion> &kept_ingestion,
                                           const SearchLimits &limits) {
	auto &context = input.context;
	vector<shared_ptr<KeptSearch>> searches;

	idx_t node_count = UBigIntSetting(context, "skein_cascades_node_count", 0);
	if (node_count == 0) {
		// One node of the search is this node: a plan for one node has no exchange and runs here, whatever it
		// reads. With one worker the search still has to choose between this node and the worker.
		node_count = MaxValue<idx_t>(planning.worker_count, 2);
	}
	if (node_count > CASCADES_MAX_NODES) {
		throw InvalidInputException("the statement would be planned for %llu nodes, the Cascades optimizer plans "
		                            "for %llu at most",
		                            node_count, CASCADES_MAX_NODES);
	}
	auto search_context = SearchContext(context, node_count);
	const auto task_limit = UBigIntSetting(context, "skein_cascades_task_limit", 0);
	const auto hints_text = StringSetting(context, "skein_cascades_stat_hints", string());
	cascades::TableStatisticsHints hints;
	if (!hints_text.empty()) {
		hints = cascades::TableStatisticsHints::Parse(hints_text);
	}

	const auto ingest_started = std::chrono::steady_clock::now();
	// (the hints live as long as the ingestion, which is kept until the plan is put together)
	auto kept_hints = make_shared_ptr<cascades::TableStatisticsHints>(hints);
	kept_ingestion = make_uniq<Ingestion>(input, planning, node_count, *kept_hints, !hints_text.empty());
	auto &ingestion = *kept_ingestion;
	ingestion.local_ctes = limits.local_ctes;
	ingestion.Ingest(root);
	search_context.bucket_hashes = ingestion.bucket_hashes;
	search_context.bucket_exchanges = BoolSetting(input.context, "skein_iceberg_bucket_exchange", true);
	if (limits.pin_initiator_leaves) {
		// (what is below an operator that stays here may still be read by the workers and gathered)
		search_context.parallel_read_for_one_node = true;
	}
	const auto ingest_micros =
	    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - ingest_started)
	        .count();

	unordered_map<idx_t, CteResult> cte_rows;
	// Where each CTE body that was searched leaves its rows
	unordered_map<idx_t, CtePlace> cte_nodes;
	for (auto &ingested : ingestion.plans) {
		auto search = make_shared_ptr<KeptSearch>();
		search->ingestion_hints = kept_hints;
		auto &result = search->result;
		result.name = ingested.name;
		result.node_count = node_count;
		result.ingest_micros = ingest_micros;
		result.researched = !limits.why.empty();
		result.researched_for = limits.why;
		search->hints = hints;
		search->derivation = make_uniq<cascades::StatisticsDerivation>(search->hints);
		search->derivation->uncounted_join_keys_are_one_value =
		    BoolSetting(context, "skein_test_no_stand_in_counts", false);
		search->optimizer = make_uniq<cascades::Optimizer>(*search->derivation);
		search->optimizer->RegisterSkeinExtensionRules();
		auto &optimizer = *search->optimizer;
		auto &memo = optimizer.GetMemo();
		if (limits.pin_initiator_leaves) {
			// (per plan: the readers of a CTE that has to stay here are known once its body is searched)
			search_context.pinned_origins = ingestion.InitiatorOnlyOrigins();
		}
		memo.SetContext(search_context);
		ingestion.PlaceCteReads(ingested.plan, cte_nodes);

		const auto started = std::chrono::steady_clock::now();
		auto plan_root = optimizer.AddGroup(ingested.plan);
		SetIngestedStatistics(memo, ingestion, *search->derivation, cte_rows);
		if (ingest_only) {
			result.case_file = cascades::MemoToCaseFile(memo, cascades::EffectiveTaskLimit(task_limit), plan_root.first,
			                                            plan_root.second, result.name);
		} else {
			optimizer.SetTaskLimit(task_limit);
			if (!optimizer.Search(plan_root.first, plan_root.second)) {
				search->search_error = "task_budget_exceeded";
				result.error = "the search did not end within its " +
				               std::to_string(cascades::EffectiveTaskLimit(task_limit)) + " tasks";
			} else {
				try {
					search->plan = optimizer.BuildBestPlan(plan_root.first, plan_root.second);
				} catch (const cascades::Error &error) {
					if (error.kind != cascades::ErrorKind::UNSUPPORTED) {
						throw;
					}
					search->search_error = "no_plan_at_root";
					result.error = error.what();
				}
			}
			result.micros =
			    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - started)
			        .count();
			result.tasks = optimizer.ExecutedTasks();
			if (search->plan) {
				VerifyCascadesPlan(*search->plan, ingestion);
				result.plan_text = ingestion.WithDisplayNames(RenderCascadesPlan(*search->plan, memo));
				result.initiator_violations = FindInitiatorViolations(*search->plan, ingestion);
			}
			// The body of a CTE is asked for on one node, as what reads a CTE on this node needs it: its plan pays
			// for a gather of all its rows, which a body in the stages of its readers never does. So the body is
			// also asked for on the nodes, spread in any way, and that plan is the one its readers are planned
			// with when it is the cheaper; the plan for one node is kept for a body that ends up not staged.
			if (search->plan && ingested.is_cte && result.initiator_violations.empty() &&
			    BoolSetting(context, "skein_cte_stages", true) && !limits.local_ctes.count(ingested.cte_index.index) &&
			    plan_root.second.sorting.empty() && !plan_root.second.distribution.is_replicated &&
			    plan_root.second.distribution.node_count <= 1) {
				auto spread = plan_root.second;
				spread.distribution = cascades::DistributionDescription();
				spread.distribution.node_count = node_count;
				cascades::PlanNodePtr spread_plan;
				if (optimizer.SearchAlso(plan_root.first, spread)) {
					try {
						spread_plan = optimizer.BuildBestPlan(plan_root.first, spread);
					} catch (const cascades::Error &error) {
						if (error.kind != cascades::ErrorKind::UNSUPPORTED) {
							throw;
						}
					}
				}
				result.tasks = optimizer.ExecutedTasks();
				if (spread_plan && spread_plan->cost < search->plan->cost &&
				    spread_plan->step->kind != cascades::StepKind::EXCHANGE &&
				    FindInitiatorViolations(*spread_plan, ingestion).empty()) {
					VerifyCascadesPlan(*spread_plan, ingestion);
					search->single_plan = std::move(search->plan);
					search->single_text = std::move(result.plan_text);
					search->plan = std::move(spread_plan);
					result.plan_text = ingestion.WithDisplayNames(RenderCascadesPlan(*search->plan, memo));
				}
			}
		}
		result.groups = memo.GetGroupCount();
		result.columns_json = ingestion.DisplayNamesJson();
		if (ingested.is_cte) {
			search->derivation->DeriveStatistics(memo, plan_root.first);
			auto &returned = cte_rows[ingested.cte_index.index];
			returned.statistics = *memo.GetGroup(plan_root.first)->statistics;
			returned.header = ingested.plan.step->output_header;
			auto place = search->plan ? CtePlaceOf(*search->plan, memo, ingestion) : CtePlace();
			if (place.node_count == 0) {
				ingestion.KeepCteLocal(ingested.cte_index.index);
			} else {
				cte_nodes[ingested.cte_index.index] = std::move(place);
			}
		}
		searches.push_back(std::move(search));
	}
	return searches;
}

//! Whether the chosen plan has stages (`stages`), and whether one of them does more than read, filter and compute
//! columns (`work`). `staged`: `node` is below an exchange.
void FindStageWork(const cascades::PlanNode &node, bool staged, bool &stages, bool &work) {
	const auto kind = node.step->kind;
	if (kind == cascades::StepKind::EXCHANGE) {
		stages = true;
		staged = true;
	} else if (staged && kind != cascades::StepKind::READ && kind != cascades::StepKind::FILTER &&
	           kind != cascades::StepKind::EXPRESSION) {
		work = true;
	}
	for (auto &child : node.children) {
		FindStageWork(*child, staged, stages, work);
	}
}

//! A scan copied field by field, its bind data by its own Copy: a scan that refuses to be serialized (an
//! iceberg_scan that stays on this node) is copied all the same
unique_ptr<LogicalOperator> CopyScan(const LogicalGet &get) {
	auto copy = make_uniq<LogicalGet>(get.table_index, get.function, get.bind_data ? get.bind_data->Copy() : nullptr,
	                                  get.returned_types, get.names, get.virtual_columns);
	copy->bind_info = get.bind_info;
	copy->projection_ids = get.projection_ids;
	copy->table_filters = std::move(*get.table_filters.Copy());
	copy->parameters = get.parameters;
	copy->named_parameters = get.named_parameters;
	copy->source_ordinality = get.source_ordinality;
	copy->input_table_types = get.input_table_types;
	copy->input_table_names = get.input_table_names;
	copy->projected_input = get.projected_input;
	copy->extra_info.file_filters = get.extra_info.file_filters;
	if (get.extra_info.file_filter_expressions) {
		vector<unique_ptr<Expression>> expressions;
		for (auto &expression : *get.extra_info.file_filter_expressions) {
			expressions.push_back(expression->Copy());
		}
		copy->extra_info.file_filter_expressions = std::move(expressions);
	}
	copy->extra_info.total_files = get.extra_info.total_files;
	copy->extra_info.filtered_files = get.extra_info.filtered_files;
	if (get.extra_info.sample_options) {
		copy->extra_info.sample_options = get.extra_info.sample_options->Copy();
	}
	copy->has_pushed_projection = get.has_pushed_projection;
	if (get.at_clause) {
		copy->at_clause = make_uniq<BoundAtClause>(get.at_clause->Unit(), get.at_clause->GetValue());
	}
	copy->dynamic_filters = get.dynamic_filters;
	copy->ordinality_idx = get.ordinality_idx;
	if (get.row_group_order_options) {
		copy->row_group_order_options = make_uniq<RowGroupOrderOptions>(*get.row_group_order_options);
	}
	copy->scan_partition_indices = get.scan_partition_indices;
	auto column_ids = get.GetColumnIds();
	copy->SetColumnIds(std::move(column_ids));
	copy->types = get.types;
	copy->estimated_cardinality = get.estimated_cardinality;
	copy->has_estimated_cardinality = get.has_estimated_cardinality;
	return std::move(copy);
}

//! A copy of `op` for when the chosen plan cannot be put together, made one operator at a time where the whole
//! refuses to be serialized: a scan that refuses is copied by CopyScan, any other operator that refuses makes
//! the copy fail
unique_ptr<LogicalOperator> CopyByOperator(ClientContext &context, LogicalOperator &op) {
	try {
		return op.Copy(context);
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
	}
	vector<unique_ptr<LogicalOperator>> children;
	for (auto &child : op.children) {
		children.push_back(CopyByOperator(context, *child));
	}
	unique_ptr<LogicalOperator> copy;
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		copy = CopyScan(op.Cast<LogicalGet>());
	} else {
		// (the operator alone, its inputs put back whatever happens)
		auto inputs = std::move(op.children);
		op.children.clear();
		try {
			copy = op.Copy(context);
		} catch (...) {
			op.children = std::move(inputs);
			throw;
		}
		op.children = std::move(inputs);
	}
	copy->children = std::move(children);
	return copy;
}

string PlanText(const vector<shared_ptr<KeptSearch>> &searches) {
	string text;
	for (auto &search : searches) {
		auto &result = search->result;
		if (searches.size() > 1 || result.name != "main") {
			text += result.name + ":\n";
		}
		if (!result.error.empty()) {
			text += "no plan: " + result.error + "\n";
		}
		text += result.plan_text;
		for (auto &violation : result.initiator_violations) {
			text += "only this node can run: " + violation + "\n";
		}
	}
	return text;
}

//! While it lives, the scans of CSV files under an operator are written by their arguments: DuckDB's CSV reader
//! refuses to serialize what it bound, so a copy of the plan binds such a scan anew, as it does a function without
//! a serializer.
class CsvScansByArguments {
public:
	explicit CsvScansByArguments(LogicalOperator &op) {
		Visit(op);
	}
	~CsvScansByArguments() {
		for (auto &entry : scans) {
			entry.get.get().function.serialize = entry.serialize;
			entry.get.get().function.deserialize = entry.deserialize;
		}
	}

private:
	struct Entry {
		reference<LogicalGet> get;
		table_function_serialize_t serialize;
		table_function_deserialize_t deserialize;
	};

	void Visit(LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = op.Cast<LogicalGet>();
			if (IsCsvScan(get) && get.function.bind) {
				scans.push_back({get, get.function.serialize, get.function.deserialize});
				get.function.serialize = nullptr;
				get.function.deserialize = nullptr;
			}
		}
		for (auto &child : op.children) {
			Visit(*child);
		}
	}

	vector<Entry> scans;
};

} // namespace

CascadesOutcome PlanWithCascades(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan,
                                 Planning &planning) {
	auto &context = input.context;
	vector<reference<LogicalOperator>> above;
	auto &root = PlannedRoot(plan, above);
	auto state = SessionState(context);
	// A statement that reads nothing of the cluster has nothing to plan here, and leaves what the last one that
	// did has (skein_cascades_last() is such a statement)
	if (!HasPlan(*root) || (!state->ingest_only && !HasClusterScan(*root))) {
		return CascadesOutcome::NOT_PLANNED;
	}
	vector<shared_ptr<KeptSearch>> searches;
	unique_ptr<Ingestion> ingestion;
	// Why the statement runs on this node, when it does
	string reason;
	try {
		SearchLimits limits;
		// (a CTE more is kept on this node each time: one search more than the statement has plans at most)
		for (idx_t attempt = 0;; attempt++) {
			searches = RunSearches(input, *root, planning, state->ingest_only, ingestion, limits);
			if (state->ingest_only) {
				break;
			}
			// A chosen plan has what cannot be run as it is, an exchange above what only this node can run: the
			// statement is searched again, once, without such candidates. What is on the way from such a leaf to
			// the root then runs on this node.
			bool leaves = false;
			for (auto &search : searches) {
				leaves = leaves || !search->result.initiator_violations.empty();
			}
			if (leaves && !limits.pin_initiator_leaves) {
				limits.pin_initiator_leaves = true;
				limits.why = "the chosen plan had an exchange above what only this node can run";
				searches = RunSearches(input, *root, planning, false, ingestion, limits);
			}
			// The readers of a CTE are some in a distributed scan and others not, or in two: its body cannot run
			// in the stages of one of them. The statement is searched again with the rows of that CTE on this node.
			vector<LoweringInput> plans;
			for (auto &search : searches) {
				if (search->plan && search->result.initiator_violations.empty()) {
					plans.emplace_back(*search->plan, search->optimizer->GetMemo(), search->single_plan.get());
				}
			}
			if (plans.size() != searches.size() || attempt > ingestion->plans.size()) {
				break;
			}
			auto keep = PlaceCtes(*ingestion, plans);
			if (keep.empty()) {
				break;
			}
			limits.local_ctes.insert(keep.begin(), keep.end());
			if (limits.why.empty()) {
				limits.why = "the readers of a CTE were not in one distributed scan";
			}
		}
	} catch (std::exception &ex) {
		// What went wrong here is told, and fails nothing
		if (state->ingest_only) {
			throw;
		}
		RethrowIfFatal(ex);
		auto failed = make_shared_ptr<KeptSearch>();
		failed->result.name = "main";
		failed->result.error = ErrorData(ex).Message();
		reason = ErrorData(ex).RawMessage();
		searches.clear();
		searches.push_back(std::move(failed));
	}
	if (state->ingest_only) {
		std::lock_guard<std::mutex> guard(state->lock);
		state->last = std::move(searches);
		return CascadesOutcome::INGESTED;
	}

	vector<LoweringInput> chosen;
	for (auto &search : searches) {
		if (!reason.empty()) {
			break;
		}
		auto &result = search->result;
		if (!search->plan) {
			reason = (result.name == "main" ? "" : result.name + ": ") + result.error;
		} else if (!result.initiator_violations.empty()) {
			reason = "only this node can run what the chosen plan has in a stage: " + result.initiator_violations[0];
		} else {
			chosen.emplace_back(*search->plan, search->optimizer->GetMemo(), search->single_plan.get());
		}
	}
	if (reason.empty() && HasParameter(*root)) {
		reason = "the statement refers to a prepared statement parameter";
	}
	bool kept_local = false;
	if (reason.empty() && StringUtil::CIEquals(StringSetting(context, "skein_fallback", DEFAULT_FALLBACK), "local")) {
		bool stages = false;
		bool work = false;
		for (auto &lowering : chosen) {
			FindStageWork(lowering.Runs(), false, stages, work);
		}
		// (workers that write the files of a COPY do more than scan)
		for (reference<unique_ptr<LogicalOperator>> slot(plan); &slot.get() != &root; slot = slot.get()->children[0]) {
			work = work || (&slot.get()->children[0] == &root && WritesFilesOfTasks(*slot.get()));
		}
		if (stages && !work) {
			reason = "skein_fallback = local: workers would only scan";
			kept_local = true;
		}
	}
	if (reason.empty()) {
		// (every CTE is in stages or on this node now: the searches ended when none was neither)
		PlaceCtes(*ingestion, chosen);
		// (a body that is not staged runs as its plan for one node: that is the one to show)
		for (idx_t i = 0; i < chosen.size() && chosen.size() == searches.size(); i++) {
			if (!chosen[i].staged && searches[i]->single_plan) {
				searches[i]->result.plan_text = searches[i]->single_text;
			}
		}
	}
	if (reason.empty()) {
		// The operators are taken apart to be put together as the chosen plan has them. When that cannot be
		// done, the statement runs as this copy of it.
		unique_ptr<LogicalOperator> backup;
		try {
			CsvScansByArguments by_arguments(*root);
			backup = CopyByOperator(context, *root);
		} catch (std::exception &ex) {
			RethrowIfFatal(ex);
			// (LogicalOperator::Copy puts its own sentence before what could not be serialized, where it catches
			// the exception: not that of an operator of a loadable extension on every platform)
			const string wrapped = "to be serializable: ";
			auto message = ErrorData(ex).RawMessage();
			auto at = message.find(wrapped);
			if (at != string::npos) {
				message = message.substr(at + wrapped.size());
			}
			reason = "the plan cannot be copied: " + message;
		}
		if (backup) {
			const auto notes = planning.notes;
			const auto cuts = planning.cuts;
			try {
				LowerCascadesPlans(input, planning, *ingestion, chosen, root, above);
			} catch (std::exception &ex) {
				RethrowIfFatal(ex);
				root = std::move(backup);
				planning.notes = notes;
				planning.cuts = cuts;
				reason = ErrorData(ex).RawMessage();
			}
		}
	}
	if (reason.empty()) {
		// A COPY that writes a directory of what a stage returns: the tasks of that stage write, each its rows
		for (reference<unique_ptr<LogicalOperator>> slot(plan); &slot.get() != &root; slot = slot.get()->children[0]) {
			if (slot.get()->type == LogicalOperatorType::LOGICAL_COPY_TO_FILE && &slot.get()->children[0] == &root) {
				TryCutCopy(planning, plan, slot.get());
				break;
			}
		}
	}
	searches.back()->result.fallback = reason;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		state->last = std::move(searches);
	}
	if (!reason.empty()) {
		planning.Note("no-cut", reason + "; the statement runs on this node");
		return kept_local ? CascadesOutcome::KEPT_LOCAL : CascadesOutcome::FAILED;
	}
	// (what stays on this node for what it evaluates, while what is below it may run on the workers)
	unordered_set<string> told;
	for (auto &origin : ingestion->Operators()) {
		if (!origin.initiator_reason.empty() && told.insert(origin.initiator_reason).second) {
			planning.Note("cascades-initiator", origin.initiator_reason);
		}
	}
	return CascadesOutcome::LOWERED;
}

void AddCascadesExplain(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	if (plan->type != LogicalOperatorType::LOGICAL_EXPLAIN ||
	    plan->Cast<LogicalExplain>().explain_type == ExplainType::EXPLAIN_ANALYZE) {
		return;
	}
	auto state = SessionState(input.context);
	string text;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		text = PlanText(state->last);
	}
	if (text.empty()) {
		return;
	}
	// One row more than the EXPLAIN returns: its rows, then the plan chosen here
	vector<LogicalType> types {LogicalType::VARCHAR, LogicalType::VARCHAR};
	auto collection = make_uniq<ColumnDataCollection>(input.context, types);
	DataChunk chunk;
	chunk.Initialize(input.context, types);
	chunk.data[0].SetValue(0, Value("cascades_plan"));
	chunk.data[1].SetValue(0, Value(text));
	chunk.SetChildCardinality(1);
	collection->Append(chunk);
	auto &binder = input.optimizer.binder;
	auto rows = make_uniq<LogicalColumnDataGet>(binder.GenerateTableIndex(), types, std::move(collection));
	plan = make_uniq<LogicalSetOperation>(binder.GenerateTableIndex(), 2, std::move(plan), std::move(rows),
	                                      LogicalOperatorType::LOGICAL_UNION, true, false);
}

vector<CascadesSearchResult> LastCascadesSearches(ClientContext &context) {
	auto state = SessionState(context);
	vector<shared_ptr<KeptSearch>> searches;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		searches = state->last;
	}
	vector<CascadesSearchResult> results;
	for (auto &search : searches) {
		auto result = search->result;
		if (search->optimizer && result.case_file.empty()) {
			result.memo_dump = search->optimizer->GetMemo().Dump();
			result.result_json =
			    cascades::SearchResultToJson(*search->optimizer, search->plan.get(), search->search_error);
		}
		results.push_back(std::move(result));
	}
	return results;
}

//===--------------------------------------------------------------------===//
// Table functions
//===--------------------------------------------------------------------===//
namespace {

struct CascadesRowsData : public TableFunctionData {
	vector<vector<Value>> rows;
};

struct CascadesRowsState : public GlobalTableFunctionState {
	idx_t next = 0;
};

unique_ptr<GlobalTableFunctionState> CascadesRowsInit(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<CascadesRowsState>();
}

void CascadesRowsFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &rows = data.bind_data->Cast<CascadesRowsData>().rows;
	auto &state = data.global_state->Cast<CascadesRowsState>();
	idx_t count = 0;
	while (state.next < rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &row = rows[state.next++];
		for (idx_t column = 0; column < row.size(); column++) {
			output.data[column].SetValue(count, row[column]);
		}
		count++;
	}
	output.SetChildCardinality(count);
}

unique_ptr<FunctionData> CascadesLastBind(ClientContext &context, TableFunctionBindInput &, vector<LogicalType> &types,
                                          vector<Identifier> &names) {
	const vector<std::pair<const char *, LogicalType>> columns {
	    {"name", LogicalType::VARCHAR},
	    {"node_count", LogicalType::UBIGINT},
	    {"tasks", LogicalType::UBIGINT},
	    {"groups", LogicalType::UBIGINT},
	    {"micros", LogicalType::BIGINT},
	    {"ingest_micros", LogicalType::BIGINT},
	    {"error", LogicalType::VARCHAR},
	    {"plan", LogicalType::VARCHAR},
	    {"initiator_violations", LogicalType::LIST(LogicalType::VARCHAR)},
	    {"memo", LogicalType::VARCHAR},
	    {"result", LogicalType::VARCHAR},
	    {"columns", LogicalType::VARCHAR},
	    {"fallback", LogicalType::VARCHAR},
	    {"researched", LogicalType::BOOLEAN},
	    {"researched_for", LogicalType::VARCHAR}};
	for (auto &column : columns) {
		names.emplace_back(column.first);
		types.push_back(column.second);
	}
	auto data = make_uniq<CascadesRowsData>();
	// (as they are now: the statement that reads them is planned next)
	for (auto &result : LastCascadesSearches(context)) {
		vector<Value> violations;
		for (auto &violation : result.initiator_violations) {
			violations.emplace_back(violation);
		}
		data->rows.push_back(
		    {Value(result.name), Value::UBIGINT(result.node_count), Value::UBIGINT(result.tasks),
		     Value::UBIGINT(result.groups), Value::BIGINT(result.micros), Value::BIGINT(result.ingest_micros),
		     result.error.empty() ? Value(LogicalType::VARCHAR) : Value(result.error), Value(result.plan_text),
		     Value::LIST(LogicalType::VARCHAR, std::move(violations)), Value(result.memo_dump),
		     Value(result.result_json), Value(result.columns_json),
		     result.fallback.empty() ? Value(LogicalType::VARCHAR) : Value(result.fallback),
		     Value::BOOLEAN(result.researched),
		     result.researched_for.empty() ? Value(LogicalType::VARCHAR) : Value(result.researched_for)});
	}
	return std::move(data);
}

#ifdef SKEIN_TESTING
unique_ptr<FunctionData> CascadesIngestBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &types, vector<Identifier> &names) {
	names.emplace_back("name");
	types.push_back(LogicalType::VARCHAR);
	names.emplace_back("case_file");
	types.push_back(LogicalType::VARCHAR);
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("skein_cascades_ingest: the statement is NULL");
	}
	Parser parser(context);
	parser.ParseQuery(StringValue::Get(input.inputs[0]));
	if (parser.statements.size() != 1) {
		throw InvalidInputException("skein_cascades_ingest takes one statement");
	}
	auto state = SessionState(context);
	vector<shared_ptr<KeptSearch>> kept;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		kept = std::move(state->last);
		state->last.clear();
	}
	vector<shared_ptr<KeptSearch>> ingested;
	{
		// The statement is planned as it would be when run, within this one: the optimizer extension sees the
		// flag, writes the case files and searches nothing
		ScopedValue<bool> ingest_only(state->ingest_only, true);
		Planner planner(context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, context);
		auto plan = optimizer.Optimize(std::move(planner.plan));
	}
	{
		std::lock_guard<std::mutex> guard(state->lock);
		ingested = std::move(state->last);
		state->last = std::move(kept);
	}
	auto data = make_uniq<CascadesRowsData>();
	for (auto &search : ingested) {
		data->rows.push_back({Value(search->result.name), Value(search->result.case_file)});
	}
	return std::move(data);
}
#endif

} // namespace

TableFunction GetCascadesLastFunction() {
	return TableFunction("skein_cascades_last", {}, CascadesRowsFunction, CascadesLastBind, CascadesRowsInit);
}

#ifdef SKEIN_TESTING
TableFunction GetCascadesIngestFunction() {
	return TableFunction("skein_cascades_ingest", {LogicalType::VARCHAR}, CascadesRowsFunction, CascadesIngestBind,
	                     CascadesRowsInit);
}
#endif

} // namespace skein
