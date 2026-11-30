#include "skein/exec/exchange.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "skein/exec/gather.hpp"
#include "skein/split/split_scan.hpp"

namespace skein {

using namespace duckdb;

namespace {

struct ExchangeScanBindData : public TableFunctionData {
	ExchangeScanBindData(idx_t exchange_p, vector<LogicalType> types_p, idx_t cte_p = DConstants::INVALID_INDEX)
	    : exchange(exchange_p), types(std::move(types_p)), cte(cte_p) {
	}

	//! The exchange whose rows the scan returns, and what the stage that writes it returns
	idx_t exchange;
	vector<LogicalType> types;
	//! The CTE the planner has the scan stand for until it reads an exchange of it (MakeCteExchangeScan)
	idx_t cte;
};

struct ExchangeScanGlobalState : public GlobalTableFunctionState {
	//! A scan that stops before its input has ended (an error, a satisfied LIMIT) stops the readers: the
	//! producers they read would otherwise wait for room in buckets nobody empties.
	~ExchangeScanGlobalState() override {
		if (input && !ended) {
			input->Cancel();
		}
	}

	shared_ptr<ExchangeInput> input;
	optional_ptr<WorkerStream> stream;
	//! The stream said CLOSED: every producer ended and everything was read
	atomic<bool> ended {false};
	idx_t max_threads = 1;

	idx_t MaxThreads() const override {
		return max_threads;
	}
};

struct ExchangeScanLocalState : public LocalTableFunctionState {
	//! The chunk the output references until the next call
	unique_ptr<DataChunk> current;
};

unique_ptr<FunctionData> ExchangeScanBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                          vector<Identifier> &) {
	throw BinderException("skein_exchange_scan is internal: it only runs in a stage of a distributed scan that "
	                      "reads the rows of another stage");
}

void ExchangeScanSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                           const BoundTableFunction &) {
	auto &bind = bind_data->Cast<ExchangeScanBindData>();
	serializer.WriteProperty(100, "types", bind.types);
	serializer.WriteProperty<idx_t>(101, "exchange", bind.exchange);
	// (only in the planner's copies of a plan: SealStage refuses a stage with such a scan)
	serializer.WritePropertyWithDefault<idx_t>(102, "cte", bind.cte, DConstants::INVALID_INDEX);
}

unique_ptr<FunctionData> ExchangeScanDeserialize(Deserializer &deserializer, BoundTableFunction &) {
	auto types = deserializer.ReadProperty<vector<LogicalType>>(100, "types");
	auto exchange = deserializer.ReadProperty<idx_t>(101, "exchange");
	auto cte = deserializer.ReadPropertyWithExplicitDefault<idx_t>(102, "cte", DConstants::INVALID_INDEX);
	return make_uniq<ExchangeScanBindData>(exchange, std::move(types), cte);
}

unique_ptr<GlobalTableFunctionState> ExchangeScanInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<ExchangeScanBindData>();
	auto session = WorkerSessionState::Get(context);
	shared_ptr<ExchangeInput> exchange;
	if (session) {
		auto entry = session->exchanges.find(bind.exchange);
		if (entry != session->exchanges.end()) {
			exchange = entry->second;
		}
	}
	// Not an InternalException: in a query that would invalidate the database, and a plan from another node can
	// get here.
	if (!exchange) {
		throw InvalidInputException("skein_exchange_scan runs only in a stage that reads an exchange: this session "
		                            "has no rows of exchange %llu to read",
		                            bind.exchange);
	}
	auto state = make_uniq<ExchangeScanGlobalState>();
	state->max_threads = NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads());
	if (session->max_threads > 0) {
		state->max_threads = MinValue(state->max_threads, session->max_threads);
	}
	state->input = std::move(exchange);
	state->stream = &state->input->Start(context);
	return std::move(state);
}

unique_ptr<LocalTableFunctionState> ExchangeScanInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                          GlobalTableFunctionState *) {
	return make_uniq<ExchangeScanLocalState>();
}

void ExchangeScanFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &global = data.global_state->Cast<ExchangeScanGlobalState>();
	auto &local = data.local_state->Cast<ExchangeScanLocalState>();
	while (true) {
		WorkerEvent event;
		switch (NextStreamEvent(context, data, *global.stream, event)) {
		case StreamPoll::CLOSED:
			global.ended = true;
			return;
		case StreamPoll::PENDING:
			return;
		case StreamPoll::EVENT:
			break;
		}
		switch (event.kind) {
		case WorkerEventKind::DATA:
			// an empty output would end the scan
			if (!event.chunk || event.chunk->size() == 0) {
				continue;
			}
			if (event.chunk->ColumnCount() != output.ColumnCount()) {
				throw InvalidInputException("skein: producer %s sent %llu columns to an exchange scan of %llu",
				                            event.node_id, event.chunk->ColumnCount(), output.ColumnCount());
			}
			local.current = std::move(event.chunk);
			// An aggregate state arrives as its layout type or, from a producer of this process, as the state
			// type itself; the column is declared with the layout type and both have the same representation.
			for (idx_t c = 0; c < output.ColumnCount(); c++) {
				output.data[c].Reinterpret(local.current->data[c]);
			}
			output.SetCardinalityUnsafe(local.current->size());
			return;
		case WorkerEventKind::END_OF_STREAM:
			continue;
		case WorkerEventKind::EXCEPTION: {
			auto type = EnumUtil::FromString<ExceptionType>(event.exception_type.c_str());
			if (event.node_id.empty()) {
				throw Exception(type, event.message);
			}
			throw Exception(type, event.message + " (on producer " + event.node_id + ")");
		}
		}
	}
}

} // namespace

TableFunction GetExchangeScanFunction() {
	TableFunction function("skein_exchange_scan", {}, ExchangeScanFunction, ExchangeScanBind, ExchangeScanInitGlobal,
	                       ExchangeScanInitLocal);
	function.order_preservation_type = OrderPreservationType::NO_ORDER;
	// the stage that reads is written against every column the stage it reads returns
	function.projection_pushdown = false;
	function.filter_pushdown = false;
	function.serialize = ExchangeScanSerialize;
	function.deserialize = ExchangeScanDeserialize;
	return function;
}

unique_ptr<LogicalGet> MakeExchangeScan(idx_t exchange, vector<LogicalType> types, TableIndex table_index) {
	vector<Identifier> names;
	for (idx_t i = 0; i < types.size(); i++) {
		names.emplace_back("c" + std::to_string(i));
	}
	auto column_count = types.size();
	auto bind_data = make_uniq<ExchangeScanBindData>(exchange, types);
	auto get = make_uniq<LogicalGet>(table_index, BoundTableFunction(GetExchangeScanFunction()), std::move(bind_data),
	                                 std::move(types), std::move(names));
	for (idx_t i = 0; i < column_count; i++) {
		get->AddColumnId(i);
	}
	get->ResolveOperatorTypes();
	return get;
}

unique_ptr<LogicalGet> MakeCteExchangeScan(idx_t cte_index, vector<LogicalType> types, TableIndex table_index) {
	auto get = MakeExchangeScan(DConstants::INVALID_INDEX, std::move(types), table_index);
	get->bind_data->Cast<ExchangeScanBindData>().cte = cte_index;
	return get;
}

optional_idx ExchangeScanCte(const LogicalGet &get) {
	if (get.function.GetName().GetIdentifierName() != "skein_exchange_scan" || !get.bind_data) {
		return optional_idx();
	}
	auto cte = get.bind_data->Cast<ExchangeScanBindData>().cte;
	return cte == DConstants::INVALID_INDEX ? optional_idx() : optional_idx(cte);
}

optional_idx ExchangeScanExchange(const LogicalGet &get) {
	if (get.function.GetName().GetIdentifierName() != "skein_exchange_scan" || !get.bind_data) {
		return optional_idx();
	}
	auto exchange = get.bind_data->Cast<ExchangeScanBindData>().exchange;
	return exchange == DConstants::INVALID_INDEX ? optional_idx() : optional_idx(exchange);
}

namespace {

//! Gives every skein_exchange_scan of a plan that reads an exchange (not one that stands for a CTE) the exchange
//! `renumber` makes of the one it reads. Only the operators are visited: no expression holds a scan.
template <class RENUMBER>
class ExchangeScanRenumber : public LogicalOperatorVisitor {
public:
	explicit ExchangeScanRenumber(RENUMBER renumber_p) : renumber(renumber_p) {
	}

	void VisitOperator(LogicalOperator &op) override {
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = op.Cast<LogicalGet>();
			if (ExchangeScanExchange(get).IsValid()) {
				auto &bind = get.bind_data->Cast<ExchangeScanBindData>();
				bind.exchange = renumber(bind.exchange);
			}
		}
		VisitOperatorChildren(op);
	}

private:
	RENUMBER renumber;
};

template <class RENUMBER>
void RenumberExchangeScans(LogicalOperator &plan, RENUMBER renumber) {
	ExchangeScanRenumber<RENUMBER> visitor(renumber);
	visitor.VisitOperator(plan);
}

} // namespace

void OffsetExchangeScans(LogicalOperator &plan, idx_t exchange_offset) {
	RenumberExchangeScans(plan, [exchange_offset](idx_t exchange) { return exchange + exchange_offset; });
}

void DropExchangeNumber(LogicalOperator &plan, idx_t removed) {
	RenumberExchangeScans(plan, [removed](idx_t exchange) { return exchange > removed ? exchange - 1 : exchange; });
}

} // namespace skein
