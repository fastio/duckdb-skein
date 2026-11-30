#include "skein/exec/stage_graph.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hash.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

idx_t FixedTaskCount(optional_idx rows, idx_t nodes, idx_t rows_per_task) {
	if (!rows.IsValid() || rows_per_task == 0 || nodes <= 1) {
		return nodes;
	}
	const auto count = rows.GetIndex();
	const auto tasks = count / rows_per_task + (count % rows_per_task == 0 ? 0 : 1);
	return MaxValue<idx_t>(1, MinValue(tasks, nodes));
}

idx_t StageMaxThreads(optional_idx rows, idx_t threads, idx_t rows_per_thread) {
	if (!rows.IsValid() || rows_per_thread == 0) {
		return 0;
	}
	const auto count = rows.GetIndex();
	const auto wanted = count / rows_per_thread + (count % rows_per_thread == 0 ? 0 : 1);
	return MaxValue<idx_t>(1, MinValue(wanted, threads));
}

//! The most rows stage `s` of `scan` handles by estimate: in its plan, or coming in from the stages it reads
static optional_idx StageHandledRows(const DistributedScan &scan, idx_t s) {
	auto &stage = scan.stages[s];
	optional_idx most = stage.handled_rows;
	idx_t read = 0;
	for (auto input : stage.inputs) {
		auto &rows = scan.stages[scan.exchanges[input].producer].estimated_rows;
		if (!rows.IsValid()) {
			return most;
		}
		read += rows.GetIndex();
	}
	if (!stage.inputs.empty() && (!most.IsValid() || read > most.GetIndex())) {
		most = read;
	}
	return most;
}

StageGraph BuildStageGraph(const DistributedScan &scan, const vector<string> &plans, idx_t worker_count,
                           idx_t rows_per_task, idx_t threads, idx_t rows_per_thread) {
	D_ASSERT(plans.size() == scan.stages.size());
	StageGraph graph;
	for (idx_t s = 0; s < scan.stages.size(); s++) {
		auto &stage = scan.stages[s];
		StageSpec spec;
		spec.plan = plans[s];
		spec.plan_text = stage.plan_text;
		spec.output_types = stage.output_types;
		if (stage.scan) {
			spec.placement = Placement::SOURCE;
		} else {
			spec.placement = stage.single ? Placement::SINGLE : Placement::FIXED;
		}
		if (stage.single) {
			spec.task_count = 1;
		} else if (stage.scan) {
			spec.task_count = worker_count;
		} else {
			spec.task_count = FixedTaskCount(stage.estimated_rows, worker_count, rows_per_task);
		}
		spec.inputs = stage.inputs;
		spec.outputs = stage.outputs;
		spec.start_after = stage.start_after;
		// (the filters that reach a stage after it started are all for one scan of it)
		if (stage.topn && (stage.start_after.empty() ||
		                   (stage.start_after[0] < scan.filters.size() &&
		                    scan.filters[stage.start_after[0]].scan_table_index == stage.topn->scan_table_index))) {
			spec.topn = stage.topn;
		}
		graph.stages.push_back(std::move(spec));
	}
	for (idx_t e = 0; e < scan.exchanges.size(); e++) {
		auto &edge = scan.exchanges[e];
		ExchangeSpec exchange;
		exchange.id = e;
		exchange.kind = edge.kind;
		exchange.producer = edge.producer;
		exchange.consumer = edge.consumer;
		exchange.keys = edge.keys;
		exchange.max_bytes = edge.max_bytes;
		if (edge.consumer == INITIATOR_STAGE) {
			exchange.order = scan.gather_order;
			exchange.limit = scan.gather_limit;
			exchange.offset = scan.gather_offset;
		}
		graph.exchanges.push_back(std::move(exchange));
	}
	// Task t of the reader of a FORWARD reads what task t of its writer wrote: both run in as many tasks
	vector<idx_t> group(graph.stages.size());
	for (idx_t s = 0; s < group.size(); s++) {
		group[s] = s;
	}
	auto root = [&](idx_t s) {
		while (group[s] != s) {
			s = group[s];
		}
		return s;
	};
	for (auto &exchange : graph.exchanges) {
		if (exchange.kind == ExchangeKind::FORWARD && exchange.consumer < group.size()) {
			group[root(exchange.consumer)] = root(exchange.producer);
		}
	}
	vector<idx_t> group_tasks(group.size(), 0);
	for (idx_t s = 0; s < group.size(); s++) {
		auto &tasks = group_tasks[root(s)];
		tasks = MaxValue(tasks, graph.stages[s].task_count);
	}
	for (idx_t s = 0; s < group.size(); s++) {
		if (graph.stages[s].placement != Placement::SINGLE) {
			graph.stages[s].task_count = group_tasks[root(s)];
		}
	}
	if (threads > 0) {
		for (idx_t s = 0; s < graph.stages.size(); s++) {
			auto rows = StageHandledRows(scan, s);
			const auto tasks = MaxValue<idx_t>(1, graph.stages[s].task_count);
			if (rows.IsValid()) {
				rows = rows.GetIndex() / tasks + (rows.GetIndex() % tasks == 0 ? 0 : 1);
			}
			graph.stages[s].max_threads = StageMaxThreads(rows, threads, rows_per_thread);
		}
	}
	graph.filters = scan.filters;
	return graph;
}

idx_t SingleStageNode(const string &graph_id, idx_t stage, const vector<ExchangeProducer> &nodes) {
	D_ASSERT(!nodes.empty());
	idx_t best = 0;
	hash_t best_hash = 0;
	for (idx_t i = 0; i < nodes.size(); i++) {
		auto key = nodes[i].worker_id + '\n' + graph_id + '\n' + std::to_string(stage);
		auto hash = Hash(key.c_str(), key.size());
		if (i == 0 || hash > best_hash) {
			best = i;
			best_hash = hash;
		}
	}
	return best;
}

void PlaceSingleStages(StageGraph &graph, optional_idx node) {
	D_ASSERT(!node.IsValid() || node.GetIndex() < graph.nodes.size());
	for (idx_t s = 0; s < graph.stages.size(); s++) {
		if (graph.stages[s].placement == Placement::SINGLE) {
			graph.stages[s].node = node.IsValid() ? node.GetIndex() : SingleStageNode(graph.graph_id, s, graph.nodes);
		}
	}
}

static bool Runs(const StageSpec &spec, idx_t node, int64_t task) {
	switch (spec.placement) {
	case Placement::SOURCE:
		return true;
	case Placement::SINGLE:
		return node == spec.node;
	default:
		return task >= 0 && NumericCast<idx_t>(task) < spec.task_count;
	}
}

bool RunsStage(const StageGraph &graph, idx_t stage, idx_t node) {
	return Runs(graph.stages[stage], node, graph.task);
}

idx_t StagesRunBy(const StageGraph &graph, int64_t task) {
	idx_t node = 0;
	if (task >= 0) {
		node = NumericCast<idx_t>(task);
	} else {
		while (node < graph.nodes.size() && graph.nodes[node].worker_id != graph.worker_id) {
			node++;
		}
	}
	idx_t count = 0;
	for (auto &spec : graph.stages) {
		if (Runs(spec, node, task)) {
			count++;
		}
	}
	return count;
}

namespace {

const char *KindName(ExchangeKind kind) {
	switch (kind) {
	case ExchangeKind::HASH:
		return "HASH";
	case ExchangeKind::BROADCAST:
		return "BROADCAST";
	case ExchangeKind::GATHER:
		return "GATHER";
	case ExchangeKind::FORWARD:
		return "FORWARD";
	}
	return "unknown";
}

const char *PlacementName(Placement placement) {
	switch (placement) {
	case Placement::SOURCE:
		return "SOURCE";
	case Placement::FIXED:
		return "FIXED";
	case Placement::SINGLE:
		return "SINGLE";
	case Placement::INITIATOR:
		return "INITIATOR";
	}
	return "unknown";
}

void CheckNodes(const StageGraph &graph) {
	if (graph.nodes.empty()) {
		throw InvalidInputException("skein: graph %s has no nodes", graph.graph_id);
	}
	bool found = false;
	for (idx_t i = 0; i < graph.nodes.size(); i++) {
		found = found || graph.nodes[i].worker_id == graph.worker_id;
		for (idx_t j = 0; j < i; j++) {
			if (graph.nodes[j].worker_id == graph.nodes[i].worker_id) {
				throw InvalidInputException("skein: graph %s lists producer %s twice", graph.graph_id,
				                            graph.nodes[i].worker_id);
			}
		}
	}
	if (!found) {
		throw InvalidInputException("skein: graph %s does not list worker %s among its nodes", graph.graph_id,
		                            graph.worker_id);
	}
	if (graph.task < -1 || graph.task >= NumericCast<int64_t>(graph.nodes.size())) {
		throw InvalidInputException("skein: graph %s has %llu nodes, worker %s cannot run task %lld", graph.graph_id,
		                            graph.nodes.size(), graph.worker_id, graph.task);
	}
	if (graph.task >= 0 && graph.nodes[NumericCast<idx_t>(graph.task)].worker_id != graph.worker_id) {
		throw InvalidInputException("skein: graph %s has task %lld run by %s, not by worker %s", graph.graph_id,
		                            graph.task, graph.nodes[NumericCast<idx_t>(graph.task)].worker_id, graph.worker_id);
	}
}

//! Task t of the consumer reads what task t of the producer writes, on nodes[t]: both stages have as many tasks,
//! and this worker has the receiver of its own
void CheckForward(const StageGraph &graph, idx_t e) {
	auto &exchange = graph.exchanges[e];
	if (!exchange.keys.empty()) {
		throw InvalidInputException("skein: exchange %llu of graph %s is a FORWARD with keys: its rows are not "
		                            "spread by keys",
		                            e, graph.graph_id);
	}
	auto &producer = graph.stages[exchange.producer];
	auto &consumer = graph.stages[exchange.consumer];
	if (producer.placement == Placement::SINGLE || consumer.placement == Placement::SINGLE) {
		throw InvalidInputException("skein: exchange %llu of graph %s is a FORWARD from stage %llu (%s) to stage "
		                            "%llu (%s): no end of a FORWARD is a SINGLE stage",
		                            e, graph.graph_id, exchange.producer, PlacementName(producer.placement),
		                            exchange.consumer, PlacementName(consumer.placement));
	}
	if (consumer.placement != Placement::FIXED) {
		throw InvalidInputException("skein: exchange %llu of graph %s is a FORWARD to stage %llu, a %s stage: a "
		                            "FORWARD goes to a FIXED stage",
		                            e, graph.graph_id, exchange.consumer, PlacementName(consumer.placement));
	}
	if (consumer.task_count != producer.task_count) {
		throw InvalidInputException("skein: exchange %llu of graph %s is a FORWARD from %llu tasks to %llu", e,
		                            graph.graph_id, producer.task_count, consumer.task_count);
	}
	if (graph.task < 0) {
		throw InvalidInputException("skein: exchange %llu of graph %s is a FORWARD, and worker %s runs no task "
		                            "to read its own rows",
		                            e, graph.graph_id, graph.worker_id);
	}
}

void CheckExchange(const StageGraph &graph, idx_t e) {
	auto &exchange = graph.exchanges[e];
	const auto count = graph.stages.size();
	if (exchange.id != e) {
		throw InvalidInputException("skein: exchange %llu of graph %s is at position %llu", exchange.id, graph.graph_id,
		                            e);
	}
	// (the initiator merges an ordered GATHER and stops reading it at its limit; the workers only keep its order)
	if (exchange.kind != ExchangeKind::GATHER && !exchange.order.empty()) {
		throw InvalidInputException("skein: exchange %llu of graph %s is a %s that keeps an order: this build "
		                            "keeps the order of the GATHER only",
		                            e, graph.graph_id, KindName(exchange.kind));
	}
	if ((exchange.limit != 0 || exchange.offset != 0) &&
	    (exchange.kind != ExchangeKind::GATHER || exchange.order.empty())) {
		throw InvalidInputException("skein: exchange %llu of graph %s has a limit or an offset: this build stops "
		                            "early only on an ordered GATHER",
		                            e, graph.graph_id);
	}
	if (exchange.max_bytes != 0 && exchange.kind != ExchangeKind::BROADCAST) {
		throw InvalidInputException("skein: exchange %llu of graph %s is a %s with a size limit: this build limits "
		                            "BROADCAST exchanges only",
		                            e, graph.graph_id, KindName(exchange.kind));
	}
	if (exchange.producer >= count) {
		throw InvalidInputException("skein: exchange %llu of graph %s is written by stage %llu of %llu", e,
		                            graph.graph_id, exchange.producer, count);
	}
	auto &outputs = graph.stages[exchange.producer].outputs;
	if (std::find(outputs.begin(), outputs.end(), e) == outputs.end()) {
		throw InvalidInputException("skein: exchange %llu of graph %s is written by stage %llu, which does not "
		                            "write it",
		                            e, graph.graph_id, exchange.producer);
	}
	if (exchange.consumer == INITIATOR_STAGE) {
		// (the rows of the last stage of every worker are what the initiator returns)
		if (exchange.kind != ExchangeKind::GATHER || exchange.producer + 1 != count) {
			throw InvalidInputException("skein: exchange %llu of graph %s goes to the initiator from stage %llu: "
			                            "only the GATHER of the last stage does",
			                            e, graph.graph_id, exchange.producer);
		}
		auto &columns = graph.stages[exchange.producer].output_types;
		for (auto &order : exchange.order) {
			if (order.column >= columns.size()) {
				throw InvalidInputException("skein: exchange %llu of graph %s is ordered by column %llu and has %llu "
				                            "columns",
				                            e, graph.graph_id, order.column, columns.size());
			}
		}
		return;
	}
	if (exchange.consumer >= count) {
		throw InvalidInputException("skein: exchange %llu of graph %s is read by no stage", e, graph.graph_id);
	}
	if (exchange.kind == ExchangeKind::FORWARD) {
		CheckForward(graph, e);
	} else if (exchange.kind == ExchangeKind::BROADCAST || exchange.kind == ExchangeKind::GATHER) {
		if (!exchange.keys.empty()) {
			throw InvalidInputException("skein: exchange %llu of graph %s is a %s with keys: its rows are not spread "
			                            "by keys",
			                            e, graph.graph_id, KindName(exchange.kind));
		}
		auto placement = graph.stages[exchange.consumer].placement;
		if (exchange.kind == ExchangeKind::GATHER && placement != Placement::SINGLE) {
			throw InvalidInputException("skein: exchange %llu of graph %s is a GATHER to stage %llu, a %s stage: a "
			                            "GATHER goes to the initiator or to a SINGLE stage",
			                            e, graph.graph_id, exchange.consumer, PlacementName(placement));
		}
	} else if (exchange.kind != ExchangeKind::HASH || exchange.keys.empty()) {
		throw InvalidInputException("skein: exchange %llu of graph %s is a %s: one a stage reads is a HASH with "
		                            "keys, a BROADCAST, a FORWARD or a GATHER to a SINGLE stage",
		                            e, graph.graph_id, KindName(exchange.kind));
	}
	if (exchange.consumer <= exchange.producer) {
		throw InvalidInputException("skein: exchange %llu of graph %s is read by stage %llu, which is not after "
		                            "stage %llu that writes it",
		                            e, graph.graph_id, exchange.consumer, exchange.producer);
	}
	auto &inputs = graph.stages[exchange.consumer].inputs;
	if (std::count(inputs.begin(), inputs.end(), e) != 1) {
		throw InvalidInputException("skein: exchange %llu of graph %s is read by stage %llu, which does not read it "
		                            "once",
		                            e, graph.graph_id, exchange.consumer);
	}
	auto &columns = graph.stages[exchange.producer].output_types;
	for (auto key : exchange.keys) {
		if (key >= columns.size()) {
			throw InvalidInputException("skein: exchange %llu of graph %s has key %llu and %llu columns", e,
			                            graph.graph_id, key, columns.size());
		}
	}
}

void CheckFilters(const StageGraph &graph) {
	const auto count = graph.stages.size();
	for (idx_t f = 0; f < graph.filters.size(); f++) {
		auto &filter = graph.filters[f];
		if (filter.id != f) {
			throw InvalidInputException("skein: filter %llu of graph %s is at position %llu", filter.id, graph.graph_id,
			                            f);
		}
		if (filter.exchange >= graph.exchanges.size() || graph.exchanges[filter.exchange].consumer == INITIATOR_STAGE) {
			throw InvalidInputException("skein: filter %llu of graph %s is collected from exchange %llu, which no "
			                            "stage of the %llu reads",
			                            f, graph.graph_id, filter.exchange, count);
		}
		if (filter.stage >= count || graph.stages[filter.stage].placement != Placement::SOURCE ||
		    filter.stage == graph.exchanges[filter.exchange].producer) {
			throw InvalidInputException("skein: filter %llu of graph %s filters stage %llu: a filter goes to a SOURCE "
			                            "stage other than the one that writes its exchange",
			                            f, graph.graph_id, filter.stage);
		}
		auto &columns = graph.stages[graph.exchanges[filter.exchange].producer].output_types;
		if (filter.columns.empty() || filter.columns.size() != filter.scan_columns.size() ||
		    filter.columns.size() != filter.scan_positions.size()) {
			throw InvalidInputException("skein: filter %llu of graph %s has %llu keys and %llu columns of the scan", f,
			                            graph.graph_id, filter.columns.size(), filter.scan_columns.size());
		}
		for (auto column : filter.columns) {
			if (column >= columns.size()) {
				throw InvalidInputException("skein: filter %llu of graph %s has key %llu and its exchange %llu "
				                            "columns",
				                            f, graph.graph_id, column, columns.size());
			}
		}
	}
	for (idx_t s = 0; s < count; s++) {
		auto &start_after = graph.stages[s].start_after;
		for (idx_t i = 0; i < start_after.size(); i++) {
			auto f = start_after[i];
			if (f >= graph.filters.size()) {
				throw InvalidInputException("skein: stage %llu of graph %s starts after filter %llu, and the graph "
				                            "has %llu filters",
				                            s, graph.graph_id, f, graph.filters.size());
			}
			if (graph.filters[f].stage != s) {
				throw InvalidInputException("skein: stage %llu of graph %s starts after filter %llu, which filters "
				                            "stage %llu",
				                            s, graph.graph_id, f, graph.filters[f].stage);
			}
			if (std::find(start_after.begin(), start_after.begin() + NumericCast<int64_t>(i), f) !=
			    start_after.begin() + NumericCast<int64_t>(i)) {
				throw InvalidInputException("skein: stage %llu of graph %s starts after filter %llu twice", s,
				                            graph.graph_id, f);
			}
		}
	}
}

} // namespace

void CheckStageGraph(const StageGraph &graph) {
	if (graph.graph_id.empty()) {
		throw InvalidInputException("skein: a sub-query with a stage graph without a graph id");
	}
	CheckNodes(graph);
	const auto count = graph.stages.size();
	if (count < 2) {
		throw InvalidInputException("skein: graph %s has %llu stages: it needs one that produces rows and one that "
		                            "reads them",
		                            graph.graph_id, count);
	}
	const auto exchange_count = graph.exchanges.size();
	idx_t gathers = 0;
	for (auto &exchange : graph.exchanges) {
		gathers += exchange.consumer == INITIATOR_STAGE ? 1 : 0;
	}
	if (gathers != 1) {
		throw InvalidInputException("skein: graph %s has %llu exchanges to the initiator, not one", graph.graph_id,
		                            gathers);
	}
	for (idx_t s = 0; s < count; s++) {
		auto &stage = graph.stages[s];
		if (stage.placement != Placement::SOURCE && stage.placement != Placement::FIXED &&
		    stage.placement != Placement::SINGLE) {
			throw InvalidInputException("skein: stage %llu of graph %s runs on %s: this build runs SOURCE, FIXED "
			                            "and SINGLE stages only",
			                            s, graph.graph_id, PlacementName(stage.placement));
		}
		if (stage.placement == Placement::SINGLE) {
			if (stage.task_count != 1) {
				throw InvalidInputException("skein: stage %llu of graph %s is a SINGLE of %llu tasks, not one", s,
				                            graph.graph_id, stage.task_count);
			}
			if (stage.node >= graph.nodes.size()) {
				throw InvalidInputException("skein: stage %llu of graph %s is a SINGLE on node %llu, and the graph "
				                            "has %llu nodes",
				                            s, graph.graph_id, stage.node, graph.nodes.size());
			}
			// (only a worker with a task has receivers)
			if (graph.nodes[stage.node].worker_id == graph.worker_id && graph.task < 0) {
				throw InvalidInputException("skein: stage %llu of graph %s is a SINGLE on worker %s, which runs no "
				                            "task",
				                            s, graph.graph_id, graph.worker_id);
			}
		} else if (stage.placement == Placement::SOURCE && stage.task_count != graph.nodes.size()) {
			throw InvalidInputException("skein: stage %llu of graph %s is a SOURCE of %llu tasks and the graph has "
			                            "%llu nodes: a SOURCE stage runs a task on every node",
			                            s, graph.graph_id, stage.task_count, graph.nodes.size());
		} else if (stage.task_count == 0 || stage.task_count > graph.nodes.size()) {
			throw InvalidInputException("skein: stage %llu of graph %s has %llu tasks and the graph %llu nodes: a "
			                            "FIXED stage runs in 1 to %llu tasks, one per node",
			                            s, graph.graph_id, stage.task_count, graph.nodes.size(), graph.nodes.size());
		}
		if (stage.outputs.empty()) {
			throw InvalidInputException("skein: stage %llu of graph %s writes no exchange", s, graph.graph_id);
		}
		for (idx_t i = 0; i < stage.outputs.size(); i++) {
			auto output = stage.outputs[i];
			if (output >= exchange_count || graph.exchanges[output].producer != s) {
				throw InvalidInputException("skein: stage %llu of graph %s writes exchange %llu, which another stage "
				                            "writes",
				                            s, graph.graph_id, output);
			}
			if (std::find(stage.outputs.begin(), stage.outputs.begin() + NumericCast<int64_t>(i), output) !=
			    stage.outputs.begin() + NumericCast<int64_t>(i)) {
				throw InvalidInputException("skein: stage %llu of graph %s writes exchange %llu twice", s,
				                            graph.graph_id, output);
			}
		}
		for (auto input : stage.inputs) {
			if (input >= exchange_count || graph.exchanges[input].consumer != s) {
				throw InvalidInputException("skein: stage %llu of graph %s reads exchange %llu, which goes elsewhere",
				                            s, graph.graph_id, input);
			}
			// Every worker runs a task of a SOURCE stage, and every task of a BROADCAST gets all of its rows: what
			// one task reads of a HASH would be the rows of a part of the workers.
			auto kind = graph.exchanges[input].kind;
			if (stage.placement == Placement::SOURCE && kind != ExchangeKind::BROADCAST) {
				throw InvalidInputException("skein: stage %llu of graph %s is a SOURCE and reads exchange %llu, a %s: "
				                            "a SOURCE stage reads BROADCAST exchanges only",
				                            s, graph.graph_id, input, KindName(kind));
			}
			// (the one task of a SINGLE stage reads all the rows of what it reads)
			if (stage.placement == Placement::SINGLE && kind == ExchangeKind::HASH) {
				throw InvalidInputException("skein: stage %llu of graph %s is a SINGLE and reads exchange %llu, a "
				                            "HASH: a SINGLE stage reads GATHER and BROADCAST exchanges only",
				                            s, graph.graph_id, input);
			}
		}
		// (a worker without a task runs the SOURCE stages and has no receivers)
		if (stage.placement == Placement::SOURCE && !stage.inputs.empty() && graph.task < 0) {
			throw InvalidInputException("skein: stage %llu of graph %s is a SOURCE that reads an exchange, and worker "
			                            "%s runs no task to receive it",
			                            s, graph.graph_id, graph.worker_id);
		}
		if (stage.plan.empty() && (graph.task >= 0 || stage.placement == Placement::SOURCE)) {
			throw InvalidInputException("skein: graph %s has no plan of stage %llu for worker %s", graph.graph_id, s,
			                            graph.worker_id);
		}
	}
	for (idx_t e = 0; e < exchange_count; e++) {
		CheckExchange(graph, e);
	}
	CheckFilters(graph);
}

namespace {

string DescribeExchange(const DistributedScan &scan, const ExchangeSpec &exchange) {
	string kind = KindName(exchange.kind);
	if (exchange.kind == ExchangeKind::BROADCAST && exchange.max_bytes > 0) {
		return StringUtil::Format("exchange %llu (%s, at most %llu bytes per task)", exchange.id, kind,
		                          exchange.max_bytes);
	}
	if (exchange.kind == ExchangeKind::GATHER && !exchange.order.empty()) {
		auto by = scan.gather_order_text.empty() ? string("its sort key") : scan.gather_order_text;
		auto result = StringUtil::Format("exchange %llu (%s, ordered by %s", exchange.id, kind, by);
		if (exchange.limit > 0) {
			result += StringUtil::Format(", limit %llu", exchange.limit);
		}
		if (exchange.offset > 0) {
			result += StringUtil::Format(", offset %llu", exchange.offset);
		}
		return result + ")";
	}
	if (exchange.keys.empty()) {
		return StringUtil::Format("exchange %llu (%s)", exchange.id, kind);
	}
	D_ASSERT(exchange.id < scan.exchanges.size());
	auto &edge = scan.exchanges[exchange.id];
	vector<string> names;
	for (idx_t k = 0; k < exchange.keys.size(); k++) {
		const bool named = k < edge.keys.size() && k < edge.key_names.size() && edge.keys[k] == exchange.keys[k];
		names.push_back(named ? edge.key_names[k] : "#" + std::to_string(exchange.keys[k]));
	}
	return StringUtil::Format("exchange %llu (%s of %s)", exchange.id, kind, StringUtil::Join(names, ", "));
}

} // namespace

vector<string> DescribeStage(const DistributedScan &scan, const StageGraph &graph, idx_t stage) {
	D_ASSERT(stage < graph.stages.size() && graph.stages.size() == scan.stages.size());
	auto &spec = graph.stages[stage];
	vector<string> result;
	string placement = PlacementName(spec.placement);
	if (spec.placement == Placement::SINGLE) {
		result.push_back(spec.node < graph.nodes.size() ? placement + " on " + graph.nodes[spec.node].worker_id
		                                                : placement);
	} else {
		result.push_back(spec.task_count == 0 ? placement : StringUtil::Format("%s x%llu", placement, spec.task_count));
	}
	for (auto input : spec.inputs) {
		auto &exchange = graph.exchanges[input];
		result.push_back(
		    StringUtil::Format("reads %s from stage %llu", DescribeExchange(scan, exchange), exchange.producer));
	}
	if (!spec.start_after.empty()) {
		vector<string> builders;
		for (auto f : spec.start_after) {
			auto producer = std::to_string(graph.exchanges[graph.filters[f].exchange].producer);
			if (std::find(builders.begin(), builders.end(), producer) == builders.end()) {
				builders.push_back(producer);
			}
		}
		result.push_back("starts after the runtime filters of stage " + StringUtil::Join(builders, ", "));
	}
	for (auto output : spec.outputs) {
		auto &exchange = graph.exchanges[output];
		auto to = exchange.consumer == INITIATOR_STAGE ? string("the initiator")
		                                               : StringUtil::Format("stage %llu", exchange.consumer);
		result.push_back(StringUtil::Format("writes %s to %s", DescribeExchange(scan, exchange), to));
	}
	return result;
}

vector<string> DescribeRoot(const DistributedScan &scan, const StageGraph &graph) {
	vector<string> result {"on the initiator"};
	for (auto &exchange : graph.exchanges) {
		if (exchange.consumer == INITIATOR_STAGE) {
			result.push_back(
			    StringUtil::Format("reads %s from stage %llu", DescribeExchange(scan, exchange), exchange.producer));
		}
	}
	return result;
}

} // namespace skein
