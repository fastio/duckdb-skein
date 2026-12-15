// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/query_history.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"

#include <deque>

namespace skein {

using namespace duckdb;

namespace {

struct HistoryState {
	mutex lock;
	std::deque<QueryRecord> records;
	uint64_t next_id = 1;
	QueryTotalCounts totals;
};

HistoryState &History() {
	static HistoryState state;
	return state;
}

string Quote(const string &text) {
	string result = "\"";
	for (auto c : text) {
		switch (c) {
		case '"':
			result += "\\\"";
			break;
		case '\\':
			result += "\\\\";
			break;
		case '\n':
			result += "\\n";
			break;
		case '\r':
			result += "\\r";
			break;
		case '\t':
			result += "\\t";
			break;
		default:
			if (static_cast<unsigned char>(c) < 0x20) {
				result += StringUtil::Format("\\u%04x", static_cast<int>(c));
			} else {
				result += c;
			}
		}
	}
	return result + "\"";
}

} // namespace

string QueryRecord::ToJSON() const {
	string json = "{\"id\":" + std::to_string(id);
	json += ",\"connection_id\":" + std::to_string(connection_id);
	json += ",\"started\":" + Quote(Timestamp::ToString(started) + "+00");
	json += ",\"elapsed_us\":" + std::to_string(elapsed_us);
	json += ",\"status\":" + Quote(error.empty() ? "ok" : "error");
	if (!error.empty()) {
		json += ",\"error\":" + Quote(error);
	}
	json += ",\"modes\":" + Quote(modes);
	json += ",\"scans\":" + std::to_string(scans);
	json += ",\"nodes\":" + std::to_string(nodes);
	if (!skipped_nodes.empty()) {
		json += ",\"skipped_nodes\":" + Quote(skipped_nodes);
	}
	json += ",\"splits\":" + std::to_string(splits);
	json += ",\"split_bytes\":" + std::to_string(split_bytes);
	json += ",\"returned_rows\":" + std::to_string(returned_rows);
	json += ",\"returned_bytes\":" + std::to_string(returned_bytes);
	json += ",\"read_rows\":" + std::to_string(read_rows);
	json += ",\"read_bytes\":" + std::to_string(read_bytes);
	json += ",\"peak_memory_bytes\":" + std::to_string(peak_memory_bytes);
	json += ",\"spill_bytes\":" + std::to_string(spill_bytes);
	json += ",\"query\":" + Quote(query) + "}";
	return json;
}

void AddQueryRecord(QueryRecord &record, idx_t keep) {
	auto &history = History();
	lock_guard<mutex> guard(history.lock);
	record.id = history.next_id++;
	auto &totals = history.totals;
	totals.statements++;
	totals.failed += record.error.empty() ? 0 : 1;
	totals.elapsed_us += record.elapsed_us > 0 ? NumericCast<idx_t>(record.elapsed_us) : 0;
	totals.read_rows += record.read_rows;
	totals.read_bytes += record.read_bytes;
	totals.returned_rows += record.returned_rows;
	totals.returned_bytes += record.returned_bytes;
	totals.spill_bytes += record.spill_bytes;
	history.records.push_back(record);
	while (history.records.size() > keep) {
		history.records.pop_front();
	}
}

QueryTotalCounts QueryTotals() {
	auto &history = History();
	lock_guard<mutex> guard(history.lock);
	return history.totals;
}

vector<QueryRecord> ListQueryRecords() {
	auto &history = History();
	lock_guard<mutex> guard(history.lock);
	return vector<QueryRecord>(history.records.begin(), history.records.end());
}

namespace {

struct QueryHistoryState : public GlobalTableFunctionState {
	vector<QueryRecord> records;
	idx_t next = 0;
};

unique_ptr<FunctionData> QueryHistoryBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                          vector<Identifier> &names) {
	child_list_t<LogicalType> columns {{"id", LogicalType::UBIGINT},
	                                   {"connection_id", LogicalType::UBIGINT},
	                                   {"started", LogicalType::TIMESTAMP_TZ},
	                                   {"elapsed_us", LogicalType::BIGINT},
	                                   {"status", LogicalType::VARCHAR},
	                                   {"error", LogicalType::VARCHAR},
	                                   {"query", LogicalType::VARCHAR},
	                                   {"modes", LogicalType::VARCHAR},
	                                   {"scans", LogicalType::BIGINT},
	                                   {"nodes", LogicalType::BIGINT},
	                                   {"skipped_nodes", LogicalType::VARCHAR},
	                                   {"splits", LogicalType::BIGINT},
	                                   {"split_bytes", LogicalType::BIGINT},
	                                   {"returned_rows", LogicalType::BIGINT},
	                                   {"returned_bytes", LogicalType::BIGINT},
	                                   {"read_rows", LogicalType::BIGINT},
	                                   {"read_bytes", LogicalType::BIGINT},
	                                   {"peak_memory_bytes", LogicalType::BIGINT},
	                                   {"spill_bytes", LogicalType::BIGINT}};
	for (auto &column : columns) {
		names.emplace_back(column.first);
		types.push_back(column.second);
	}
	return make_uniq<TableFunctionData>();
}

unique_ptr<GlobalTableFunctionState> QueryHistoryInit(ClientContext &, TableFunctionInitInput &) {
	auto state = make_uniq<QueryHistoryState>();
	state->records = ListQueryRecords();
	return std::move(state);
}

void QueryHistoryFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<QueryHistoryState>();
	auto text = [](const string &value) {
		return value.empty() ? Value(LogicalType::VARCHAR) : Value(value);
	};
	auto number = [](idx_t value) {
		return Value::BIGINT(NumericCast<int64_t>(value));
	};
	idx_t count = 0;
	for (; state.next < state.records.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		auto &record = state.records[state.next];
		output.SetValue(0, count, Value::UBIGINT(record.id));
		output.SetValue(1, count, Value::UBIGINT(record.connection_id));
		output.SetValue(2, count, Value::TIMESTAMPTZ(timestamp_tz_t(record.started)));
		output.SetValue(3, count, Value::BIGINT(record.elapsed_us));
		output.SetValue(4, count, Value(record.error.empty() ? "ok" : "error"));
		output.SetValue(5, count, text(record.error));
		output.SetValue(6, count, Value(record.query));
		output.SetValue(7, count, text(record.modes));
		output.SetValue(8, count, number(record.scans));
		output.SetValue(9, count, number(record.nodes));
		output.SetValue(10, count, text(record.skipped_nodes));
		output.SetValue(11, count, number(record.splits));
		output.SetValue(12, count, number(record.split_bytes));
		output.SetValue(13, count, number(record.returned_rows));
		output.SetValue(14, count, number(record.returned_bytes));
		output.SetValue(15, count, number(record.read_rows));
		output.SetValue(16, count, number(record.read_bytes));
		output.SetValue(17, count, number(record.peak_memory_bytes));
		output.SetValue(18, count, number(record.spill_bytes));
	}
	output.SetChildCardinality(count);
}

} // namespace

TableFunction GetQueryHistoryFunction() {
	return TableFunction("skein_query_history", {}, QueryHistoryFunction, QueryHistoryBind, QueryHistoryInit);
}

} // namespace skein
