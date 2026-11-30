// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/contracts/selftest.hpp"

#include "skein/contracts/contracts.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/vector.hpp"

namespace skein {

using duckdb::BinaryDeserializer;
using duckdb::BinarySerializer;
using duckdb::InternalException;
using duckdb::LogicalType;
using duckdb::MemoryStream;
using duckdb::Value;

namespace {

template <class T>
T RoundTrip(const T &value, idx_t &bytes) {
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	value.Serialize(serializer);
	serializer.End();
	bytes += stream.GetPosition();

	MemoryStream reader(stream.GetData(), stream.GetPosition());
	BinaryDeserializer deserializer(reader);
	deserializer.Begin();
	auto result = T::Deserialize(deserializer);
	deserializer.End();
	return result;
}

template <class T>
void Check(const char *name, const T &value, idx_t &count, idx_t &bytes) {
	auto copy = RoundTrip(value, bytes);
	if (!(copy == value)) {
		throw InternalException("skein contracts selftest: %s does not survive a BinarySerializer round trip", name);
	}
	count++;
}

SplitDesc SampleSplit(uint64_t id) {
	SplitDesc split;
	split.split_id = id;
	split.scan_id = "t0";
	split.file_path = "s3://lake/orders/data/region=eu/00000-" + std::to_string(id) + ".parquet";
	split.weight = 134217728;
	split.record_count = 1000000;
	// A piece of a large file
	split.row_begin = 20000;
	split.row_end = 40000;
	// Opaque bytes: embedded zeros and high bytes must survive
	split.payload = string("\x00\x01task\xff\x00", 8) + std::to_string(id);
	return split;
}

ScanBinding SampleBinding() {
	ScanBinding binding;
	binding.scan_id = "t0";
	binding.iceberg.metadata_json = R"({"format-version":2,"table-uuid":"00000000-0000-0000-0000-000000000000"})";
	binding.iceberg.schema_id = 3;
	binding.iceberg.snapshot_id = 7730204188433429507;
	binding.iceberg.task_type = LogicalType::STRUCT(
	    {{"file_path", LogicalType::VARCHAR},
	     {"record_count", LogicalType::BIGINT},
	     {"partition", LogicalType::STRUCT({{"2", LogicalType::VARCHAR}, {"7", LogicalType::DATE}})},
	     {"delete_files", LogicalType::LIST(LogicalType::STRUCT({{"file_path", LogicalType::VARCHAR}}))}});
	return binding;
}

} // namespace

string RunContractsSelftest() {
	idx_t count = 0;
	idx_t bytes = 0;

	Check("SplitDesc", SampleSplit(1), count, bytes);
	Check("SplitDesc (defaults)", SplitDesc(), count, bytes);

	Check("ScanBinding", SampleBinding(), count, bytes);
	// A table without a snapshot (empty table) and row group granularity
	auto no_snapshot = SampleBinding();
	no_snapshot.granularity = SplitGranularity::ROW_GROUP;
	no_snapshot.iceberg.snapshot_id = duckdb::nullopt;
	Check("ScanBinding (no snapshot)", no_snapshot, count, bytes);
	Check("ScanBinding (defaults)", ScanBinding(), count, bytes);
	// A scan of files: the options and the schema the workers bind a file with
	ScanBinding files;
	files.scan_id = "t1";
	files.format = ScanFormat::FILES;
	files.files.function = "parquet_scan";
	files.files.options["hive_partitioning"] = duckdb::Value::BOOLEAN(true);
	files.files.options["bound_schema"] =
	    duckdb::Value::STRUCT({{"id", duckdb::Value("BIGINT")}, {"dt", duckdb::Value("DATE")}});
	files.files.types = {LogicalType::BIGINT, LogicalType::DATE};
	files.files.names = {"id", "dt"};
	Check("ScanBinding (files)", files, count, bytes);
	files.files.function = "read_csv";
	files.files.sample = {duckdb::Value("s3://bucket/a.csv"), duckdb::Value("s3://bucket/b.csv")};
	Check("ScanBinding (CSV files)", files, count, bytes);
	// The standalone encoding of the Iceberg part agrees with the nested one
	if (!(IcebergQueryBinding::Decode(SampleBinding().iceberg.Encode()) == SampleBinding().iceberg) ||
	    IcebergQueryBinding::Decode(no_snapshot.iceberg.Encode()).snapshot_id.has_value()) {
		throw InternalException("skein contracts selftest: IcebergQueryBinding does not survive Encode / Decode");
	}
	count++;

	NodeInfo node {"n3", "10.0.0.3:9411", "v2.0.0-1041", "cb56736851", SKEIN_VERSION, 2};
	Check("NodeInfo", node, count, bytes);

	SubqueryRequest request;
	request.query_id = "q-20261106-7f3a/n3";
	request.initial_query_id = "q-20261106-7f3a";
	request.role = QueryRole::WORKER;
	request.deadline_us = 1794811080000000;
	request.test_expire_secrets = true;
	request.settings["TimeZone"] = Value("Asia/Shanghai");
	request.settings["Calendar"] = Value("gregorian");
	request.settings["threads"] = Value::BIGINT(12);
	request.global_settings["default_collation"] = Value("");
	request.extensions = {{"icu", "v2.1.0"}, {"json", "v2.1.0"}};
	SecretDesc secret;
	secret.type = "s3";
	secret.provider = "config";
	secret.name = "lake";
	secret.scopes = {"s3://lake/orders/"};
	secret.redact_keys = {"secret", "session_token"};
	secret.options["key_id"] = Value("AKIA...");
	secret.options["secret"] = Value("...");
	secret.options["session_token"] = Value("...");
	request.secrets = {secret};
	request.plan = string("\x00\x01\x02serialized-plan\xff", 19);
	request.plan_text = "PROJECTION <- AGGREGATE <- SKEIN_SPLIT_SCAN";
	request.output_types = {LogicalType::VARCHAR, LogicalType::DOUBLE,
	                        LogicalType::STRUCT({{"count", LogicalType::UBIGINT}, {"value", LogicalType::DOUBLE}})};
	request.gather_senders = 12;
	request.gather_buffer_bytes = 32ULL * 1024 * 1024;
	Check("SubqueryRequest", request, count, bytes);
	Check("SubqueryRequest (defaults)", SubqueryRequest(), count, bytes);
	// rows that go to the initiator in the order of a column
	request.output_order = {{2, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
	Check("SubqueryRequest (output order)", request, count, bytes);
	request.output_order.clear();
	// Workers that exchange rows: three stages, two scans hashed to a join whose rows go to the initiator; a worker
	// with a task, then one that only runs the SOURCE stages. The fields this build refuses to run travel too.
	request.plan.clear();
	request.plan_text.clear();
	request.graph = duckdb::make_uniq<StageGraph>();
	auto &graph = *request.graph;
	graph.graph_id = "0b0e4c3e-8f1d-4c55-9d3a-2f6a1c7e9b40";
	graph.worker_id = "n3";
	graph.task = 2;
	graph.nodes = {{"n2", "10.0.0.2:9411"}, {"n3", "10.0.0.3:9411"}, {"local-0", ""}};
	StageSpec left;
	left.plan = string("\x00\x01"
	                   "left-plan\xff",
	                   12);
	left.plan_text = "SKEIN_SPLIT_SCAN";
	left.output_types = {LogicalType::VARCHAR, LogicalType::BIGINT,
	                     LogicalType::STRUCT({{"count", LogicalType::UBIGINT}})};
	left.placement = Placement::SOURCE;
	left.task_count = 3;
	left.outputs = {0};
	StageSpec right = left;
	right.plan = "right-plan";
	right.output_types = {LogicalType::BIGINT};
	right.outputs = {1};
	StageSpec last;
	last.plan = string("\x00\x01"
	                   "final-plan\xff",
	                   13);
	last.plan_text = "PROJECTION <- AGGREGATE <- SKEIN_EXCHANGE_SCAN";
	last.output_types = request.output_types;
	last.placement = Placement::SINGLE;
	last.task_count = 1;
	last.node = 2;
	last.inputs = {0, 1};
	last.outputs = {2};
	graph.stages = {left, right, last};
	ExchangeSpec left_rows;
	left_rows.id = 0;
	left_rows.kind = ExchangeKind::HASH;
	left_rows.producer = 0;
	left_rows.consumer = 2;
	left_rows.keys = {1, 0};
	left_rows.order = {{1, duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_FIRST},
	                   {0, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
	left_rows.limit = 100;
	left_rows.offset = 7;
	left_rows.max_bytes = 1 << 20;
	ExchangeSpec right_rows;
	right_rows.id = 1;
	right_rows.producer = 1;
	right_rows.consumer = 2;
	right_rows.keys = {0};
	ExchangeSpec gathered;
	gathered.id = 2;
	gathered.kind = ExchangeKind::GATHER;
	gathered.producer = 2;
	gathered.consumer = INITIATOR_STAGE;
	graph.exchanges = {left_rows, right_rows, gathered};
	Check("SubqueryRequest (stage graph)", request, count, bytes);
	{
		auto copy = RoundTrip(request, bytes);
		if (!copy.graph) {
			throw InternalException("skein contracts selftest: the stage graph was lost on the way");
		}
		auto &got = *copy.graph;
		bool same = got.graph_id == graph.graph_id && got.worker_id == "n3" && got.task == 2 &&
		            got.nodes == graph.nodes && got.stages.size() == 3 && got.exchanges.size() == 3;
		for (idx_t s = 0; same && s < 3; s++) {
			auto &a = got.stages[s];
			auto &b = graph.stages[s];
			same = a.plan == b.plan && a.plan_text == b.plan_text && a.output_types == b.output_types &&
			       a.placement == b.placement && a.task_count == b.task_count && a.inputs == b.inputs &&
			       a.outputs == b.outputs && a.node == b.node;
		}
		for (idx_t e = 0; same && e < 3; e++) {
			auto &a = got.exchanges[e];
			auto &b = graph.exchanges[e];
			same = a.id == b.id && a.kind == b.kind && a.producer == b.producer && a.consumer == b.consumer &&
			       a.keys == b.keys && a.limit == b.limit && a.offset == b.offset && a.max_bytes == b.max_bytes &&
			       a.order.size() == b.order.size();
			for (idx_t o = 0; same && o < a.order.size(); o++) {
				same = a.order[o].column == b.order[o].column && a.order[o].type == b.order[o].type &&
				       a.order[o].null_order == b.order[o].null_order;
			}
		}
		if (!same || got.exchanges[2].consumer != INITIATOR_STAGE || got.exchanges[0].limit != 100 ||
		    got.exchanges[0].order[0].type != duckdb::OrderType::DESCENDING ||
		    got.stages[2].inputs != vector<idx_t> {0, 1} || got.stages[2].node != 2) {
			throw InternalException("skein contracts selftest: the stage graph changed on the way");
		}
		copy.graph->exchanges[0].keys = {0, 1};
		if (copy == request) {
			throw InternalException("skein contracts selftest: requests that differ in an exchange key compare equal");
		}
		copy.graph->exchanges[0].keys = {1, 0};
		copy.graph->exchanges[0].order[1].null_order = duckdb::OrderByNullType::NULLS_FIRST;
		if (copy == request) {
			throw InternalException(
			    "skein contracts selftest: requests that differ in an exchange order compare equal");
		}
	}
	graph.task = -1;
	graph.stages[2].plan_text.clear();
	Check("SubqueryRequest (stage graph, no task)", request, count, bytes);

	// Logs never contain sensitive fields or plan bytes; they name the graph and the task
	auto described = request.ToString();
	if (described.find("AKIA") != string::npos) {
		throw InternalException("skein contracts selftest: ToString leaks a sensitive field");
	}
	if (described.find(graph.graph_id) == string::npos || described.find("task -1 of 3, 3 stages") == string::npos ||
	    described.find("final-plan") != string::npos || described.find("left-plan") != string::npos ||
	    described.find("SKEIN_SPLIT_SCAN") != string::npos) {
		throw InternalException("skein contracts selftest: ToString does not describe the stage graph as expected");
	}

	return "ok: " + std::to_string(count) + " contracts round-tripped, " + std::to_string(bytes) + " bytes";
}

} // namespace skein
