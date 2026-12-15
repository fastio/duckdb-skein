// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// skein shared contracts: SubqueryRequest, the payload of the Query frame
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/split.hpp"

#include "duckdb/common/column_index.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/enums/order_type.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/types.hpp"

namespace skein {

enum class QueryRole : uint8_t {
	INITIATOR = 0,
	//! Written to the session's skein_role on the worker; prevents recursive distribution
	WORKER = 1,
};

struct ExtensionRef {
	string name;
	string version;

	void Serialize(duckdb::Serializer &serializer) const;
	static ExtensionRef Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ExtensionRef &other) const;
};

//! A secret of the initiator that applies to the table a sub-query reads: configured by the user or issued by the
//! catalog. Sensitive: the worker registers it for the transaction of the sub-query only; it never appears in SQL
//! text, logs or profiles.
struct SecretDesc {
	//! Secret type, e.g. "s3"
	string type;
	string provider;
	string name;
	//! Path prefixes the secret applies to
	vector<string> scopes;
	//! Names of the options that are redacted when the secret is displayed
	vector<string> redact_keys;
	//! Secret parameters (key_id, secret, session_token, region, endpoint, ...)
	duckdb::map<string, duckdb::Value> options;

	void Serialize(duckdb::Serializer &serializer) const;
	static SecretDesc Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const SecretDesc &other) const;
};

struct ExchangeProducer {
	//! The name the worker runs under: a node id, or local-<n> for a worker in the initiator's process
	string worker_id;
	//! host:port of the brpc server of its node, where the receivers of the tasks it runs take rows; empty for
	//! a worker in the initiator's process when that process does not listen
	string address;

	void Serialize(duckdb::Serializer &serializer) const;
	static ExchangeProducer Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ExchangeProducer &other) const;
};

enum class ExchangeKind : uint8_t {
	//! Each row goes to the consumer task its keys hash to
	HASH = 0,
	//! Every row goes to every consumer task
	BROADCAST = 1,
	//! Every row goes to one place: the initiator (INITIATOR_STAGE), or the one task of a SINGLE stage
	GATHER = 2,
	//! The rows of producer task t go to consumer task t, on the same node: neither stage is SINGLE
	FORWARD = 3,
	//! Each chunk of rows goes to the next consumer task in turn: the rows are spread evenly, by no key
	ROUND_ROBIN = 4,
};

//! Where the tasks of a stage run
enum class Placement : uint8_t {
	//! A stage that scans: task t on nodes[t], every worker runs its task
	SOURCE = 0,
	//! A stage that only reads exchanges: task t on nodes[t], in as many tasks as nodes or fewer
	FIXED = 1,
	//! One task on one node
	SINGLE = 2,
	//! On the initiator: no build runs such a stage (CheckStageGraph refuses it); the value stays taken on the wire
	INITIATOR = 3,
};

} // namespace skein

namespace duckdb {
// The names of the enums of a sub-query (Serializer and Deserializer use them for an enum written as a string)
template <>
const char *EnumUtil::ToChars<skein::QueryRole>(skein::QueryRole value);
template <>
skein::QueryRole EnumUtil::FromString<skein::QueryRole>(const char *value);
template <>
const char *EnumUtil::ToChars<skein::ExchangeKind>(skein::ExchangeKind value);
template <>
skein::ExchangeKind EnumUtil::FromString<skein::ExchangeKind>(const char *value);
template <>
const char *EnumUtil::ToChars<skein::Placement>(skein::Placement value);
template <>
skein::Placement EnumUtil::FromString<skein::Placement>(const char *value);
} // namespace duckdb

namespace skein {

//! The consumer of the exchange whose rows go to the initiator
static constexpr idx_t INITIATOR_STAGE = duckdb::DConstants::INVALID_INDEX;

//! A column an exchange keeps its rows ordered by
struct OrderSpec {
	idx_t column = 0;
	duckdb::OrderType type = duckdb::OrderType::ASCENDING;
	duckdb::OrderByNullType null_order = duckdb::OrderByNullType::NULLS_LAST;

	void Serialize(duckdb::Serializer &serializer) const;
	static OrderSpec Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const OrderSpec &other) const;
};

//! The rows that move from the tasks of one stage to those of another, or to the initiator
struct ExchangeSpec {
	//! Its position in StageGraph::exchanges
	idx_t id = 0;
	ExchangeKind kind = ExchangeKind::HASH;
	//! The stage that writes it and the one that reads it: positions in StageGraph::stages, or INITIATOR_STAGE
	idx_t producer = 0;
	idx_t consumer = INITIATOR_STAGE;
	//! HASH: the columns of the producer's output that decide the consumer task of a row
	vector<idx_t> keys;
	vector<OrderSpec> order;
	idx_t limit = 0;
	idx_t offset = 0;
	//! BROADCAST: what a consumer task that waits for a runtime filter takes of it before its senders wait
	idx_t max_bytes = 0;
	//! HASH: the one key is a bucket number, and the consumer task of a row is that number modulo the tasks
	bool by_bucket = false;

	void Serialize(duckdb::Serializer &serializer) const;
	static ExchangeSpec Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ExchangeSpec &other) const;
};

//! Of a stage whose plan has a top-n over its scan of splits, ordered first by a column of that scan: what a filter
//! of the scan made of the top-n's current bound is. Rows of the scan worse than the bound of any task cannot be
//! among the top n rows.
struct TopNFilterSpec {
	//! The table index of the scan in the stage's plan, and the position among the columns it reads of the column
	//! the top-n orders by first: what the filters of the scan are keyed by
	idx_t scan_table_index = 0;
	idx_t scan_position = 0;
	duckdb::LogicalType type;
	bool descending = false;
	bool nulls_first = false;
	//! The top-n orders by that column only: a row equal to the bound is not needed either
	bool single_key = true;

	void Serialize(duckdb::Serializer &serializer) const;
	static TopNFilterSpec Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const TopNFilterSpec &other) const;
};

//! One stage of a sub-query whose workers exchange rows
struct StageSpec {
	//! The stage's plan serialized with BinarySerializer (plan-codec). Empty, as plan_text, in the graph of a
	//! worker that does not run the stage (RunsStage): a worker is sent the plans of its own stages only.
	string plan;
	//! EXPLAIN text of the plan; logs and execution reports only
	string plan_text;
	//! The deserialized plan must produce exactly these types
	vector<duckdb::LogicalType> output_types;
	Placement placement = Placement::SOURCE;
	idx_t task_count = 0;
	//! The exchanges it reads, in the order of the skein_exchange_scans of its plan
	vector<idx_t> inputs;
	//! The exchanges it writes
	vector<idx_t> outputs;
	//! SINGLE: the entry of StageGraph::nodes its one task runs on; otherwise unused
	idx_t node = 0;
	//! The filters (positions in StageGraph::filters) it waits for before it runs: until the initiator releases
	//! it, the run is cancelled, or twice StageGraph::filter_wait_ms has passed since the worker began its run
	vector<idx_t> start_after;
	//! Present when its top-n filters its scan of splits by the bound the tasks of the stage report
	duckdb::optional<TopNFilterSpec> topn;

	void Serialize(duckdb::Serializer &serializer) const;
	static StageSpec Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const StageSpec &other) const;
};

//! A filter the rows of one exchange give the scan of another stage: every task of the stage that writes the
//! exchange tells the initiator when it has written all its rows
struct RuntimeFilterSpec {
	//! Its position in StageGraph::filters
	idx_t id = 0;
	//! The exchange whose producer collects the values, and the columns of its output that are join keys
	idx_t exchange = 0;
	vector<idx_t> columns;
	//! The stage whose scan it filters, the table index of that scan in its plan and the scan's column of each key
	idx_t stage = 0;
	idx_t scan_table_index = 0;
	vector<duckdb::ColumnIndex> scan_columns;
	//! Per key, the position of its column among the columns the scan reads: what the filters of the scan are
	//! keyed by
	vector<idx_t> scan_positions;
	//! The size of the bloom filter of each key the tasks collect besides their values; 0: none
	idx_t bloom_bytes = 0;
	//! None is collected because the estimate of the build side wants one larger than the limit
	bool bloom_over_limit = false;

	void Serialize(duckdb::Serializer &serializer) const;
	static RuntimeFilterSpec Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const RuntimeFilterSpec &other) const;
};

//! Present when the workers of the sub-query exchange rows: the stages and exchanges of the scan, and the part of
//! them this worker runs
struct StageGraph {
	//! Unique across initiators (a UUID per execution of the scan)
	string graph_id;
	//! This worker's own entry in `nodes`
	string worker_id;
	//! This worker's position in `nodes`: it runs task `task` of every FIXED stage that has that many tasks; -1: it
	//! runs only the SOURCE stages
	int64_t task = -1;
	//! Task t of a stage runs on nodes[t]; the task of a SINGLE stage on nodes[StageSpec::node]
	vector<ExchangeProducer> nodes;
	//! Every stage reads only stages before it; the output of the last one is the GATHER to the initiator
	vector<StageSpec> stages;
	vector<ExchangeSpec> exchanges;
	//! Each stage links its joins to the scans of its own they can filter while it runs (DuckDB's join filters)
	bool join_filters = false;
	//! The filters the joins of one stage give the scans of others (StageSpec::start_after)
	vector<RuntimeFilterSpec> filters;
	//! How long the initiator waits for the filters a stage starts after (skein_runtime_filter_wait_ms)
	idx_t filter_wait_ms = 0;

	void Serialize(duckdb::Serializer &serializer) const;
	//! Returns a pointer so that SubqueryRequest can read it as an optional property
	static duckdb::unique_ptr<StageGraph> Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const StageGraph &other) const;
};

struct SubqueryRequest {
	//! The scan the sub-query is part of (a UUID): the initiator's receiver and its split requests go by it
	string query_id;
	//! The user's query; cancellation and log correlation use it
	string initial_query_id;
	QueryRole role = QueryRole::WORKER;
	//! Worker-side timeout for orphan cleanup, microseconds since epoch (UTC); 0 = none
	int64_t deadline_us = 0;
	//! All session-level settings of the initiator minus the excluded ones; applied before execution
	duckdb::map<string, duckdb::Value> settings;
	//! Global settings that affect results; the worker compares them and refuses to run on mismatch
	duckdb::map<string, duckdb::Value> global_settings;
	//! Extensions loaded on the initiator; loaded on the worker before the plan is deserialized
	vector<ExtensionRef> extensions;
	vector<SecretDesc> secrets;
	//! Testing: the worker registers the secrets with credentials storage refuses, as if they had expired
	bool test_expire_secrets = false;
	//! The worker sub-plan serialized with BinarySerializer (plan-codec); empty with a stage graph, whose stages
	//! carry their plans
	string plan;
	//! EXPLAIN text of the sub-plan; logs and execution reports only
	string plan_text;
	//! The deserialized plan must produce exactly these types, or the worker answers with Exception. With a
	//! stage graph these are the types of its last stage: what the sub-query returns to the initiator.
	vector<duckdb::LogicalType> output_types;
	//! Set when the workers of the sub-query exchange rows; not written when absent
	duckdb::unique_ptr<StageGraph> graph;
	//! The build of the initiator; a worker runs no sub-query of another build
	uint32_t protocol_version = 0;
	string duckdb_source_id;
	string skein_version;
	//! host:port of the initiator's brpc server: where the rows go and the splits and secrets are asked for
	string reply_address;
	//! Remote workers that send rows to the initiator's gather receiver; 0: not told
	idx_t gather_senders = 0;
	//! The limit of that receiver (skein_gather_buffer_bytes); 0: not told
	idx_t gather_buffer_bytes = 0;
	//! Without a stage graph: the columns the rows go to the initiator ordered by, in the order the plan returns
	//! them; empty when their order does not matter. With one, the GATHER exchange says so.
	vector<OrderSpec> output_order;

	//! Short description for logs; leaves out secrets and the plan bytes of every stage
	string ToString() const;

	void Serialize(duckdb::Serializer &serializer) const;
	static SubqueryRequest Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const SubqueryRequest &other) const;
};

} // namespace skein
