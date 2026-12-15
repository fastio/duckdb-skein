// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Reading the settings of skein, and the defaults they are registered with
//
// Every setting is registered when the extension loads (LoadInternal), so a lookup finds it with its default; what a
// reader falls back on is only for a value that is NULL, and is the registered default, defined here once for both.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

namespace skein {

using duckdb::idx_t;
using duckdb::string;

// The registered defaults of the settings a reader falls back on
inline constexpr idx_t DEFAULT_LOCAL_WORKERS = 0;
inline constexpr idx_t DEFAULT_SPLIT_READAHEAD = 2;
inline constexpr bool DEFAULT_SPLIT_AFFINITY = true;
inline constexpr bool DEFAULT_COPY_SUCCESS_FILE = false;
inline constexpr bool DEFAULT_PARQUET_VALUE_SPANS = true;
inline constexpr idx_t DEFAULT_STEAL_WAIT_MS = 0;
inline constexpr idx_t DEFAULT_SPLIT_WAIT_MS = 100;
inline constexpr idx_t DEFAULT_GATHER_BUFFER_BYTES = 32ULL * 1024 * 1024;
inline constexpr bool DEFAULT_ALLOW_APPROX = false;
inline constexpr bool DEFAULT_RUNTIME_FILTERS = true;
inline constexpr idx_t DEFAULT_RUNTIME_FILTER_WAIT_MS = 200;
//! skein_broadcast_row_limit
inline constexpr idx_t DEFAULT_BROADCAST_ROW_LIMIT = 15000000;
inline constexpr bool DEFAULT_LATE_RUNTIME_FILTERS = true;
inline constexpr idx_t DEFAULT_RUNTIME_FILTER_MAX_BUILD_ROWS = 0;
inline constexpr idx_t DEFAULT_RUNTIME_FILTER_BLOOM_MAX_BYTES = 1024 * 1024;
inline constexpr idx_t DEFAULT_SPLIT_MAX_BYTES = 256ULL * 1024 * 1024;
inline constexpr bool DEFAULT_RETRY_LOST_WORKERS = true;
inline constexpr bool DEFAULT_INLINE_SHARED_SCANS = true;
inline constexpr bool DEFAULT_DISTRIBUTE_CATALOG_TABLES = true;
inline constexpr bool DEFAULT_DISTRIBUTE_FILES = true;
inline constexpr bool DEFAULT_REQUIRE_DISTRIBUTED = false;
inline constexpr const char *DEFAULT_ORDER_DEPENDENT = "allow";
inline constexpr const char *DEFAULT_FALLBACK = "scan";
inline constexpr bool DEFAULT_RANK_PRUNE = true;
inline constexpr idx_t DEFAULT_EXCHANGE_BUFFER_BYTES = 32ULL * 1024 * 1024;
inline constexpr idx_t DEFAULT_WORKER_THREADS = 0;
inline constexpr const char *DEFAULT_STATEMENT_MEMORY_LIMIT = "80%";
inline constexpr idx_t DEFAULT_QUERY_TIMEOUT_MS = 3600000;
inline constexpr idx_t DEFAULT_NODE_TIMEOUT_MS = 15000;
inline constexpr idx_t DEFAULT_MAX_ROWS_TO_READ = 0;
inline constexpr idx_t DEFAULT_MAX_BYTES_TO_READ = 0;
inline constexpr idx_t DEFAULT_MAX_STATEMENTS = 256;
inline constexpr idx_t DEFAULT_STATEMENT_QUEUE_WAIT_MS = 60000;
inline constexpr idx_t DEFAULT_MAX_SUBQUERIES = 0;
inline constexpr idx_t DEFAULT_MAX_STAGES = 0;
inline constexpr idx_t DEFAULT_ADMISSION_WAIT_MS = 10000;
inline constexpr idx_t DEFAULT_STAGE_DRIVERS = 2;
inline constexpr idx_t DEFAULT_CONNECTION_POOL_SIZE = 64;
inline constexpr idx_t DEFAULT_QUERY_HISTORY_SIZE = 100;
inline constexpr idx_t DEFAULT_MAX_NODES = 0;
inline constexpr const char *DEFAULT_WIRE_COMPRESSION = "lz4";

//! The value of setting `name` of `context` (a ClientContext, or a DatabaseInstance for the node's own value);
//! false when it is not known or NULL
template <class CONTEXT>
bool TryGetSetting(CONTEXT &context, const string &name, duckdb::Value &value) {
	return context.TryGetCurrentSetting(duckdb::Identifier(name), value) && !value.IsNull();
}

//! A BOOLEAN setting, `otherwise` when it has no value
template <class CONTEXT>
bool BoolSetting(CONTEXT &context, const string &name, bool otherwise) {
	duckdb::Value value;
	if (!TryGetSetting(context, name, value)) {
		return otherwise;
	}
	return duckdb::BooleanValue::Get(value.DefaultCastAs(duckdb::LogicalType::BOOLEAN));
}

//! A UBIGINT setting, `otherwise` when it has no value
template <class CONTEXT>
idx_t UBigIntSetting(CONTEXT &context, const string &name, idx_t otherwise) {
	duckdb::Value value;
	if (!TryGetSetting(context, name, value)) {
		return otherwise;
	}
	return duckdb::UBigIntValue::Get(value.DefaultCastAs(duckdb::LogicalType::UBIGINT));
}

//! A VARCHAR setting as it was typed, `otherwise` when it has no value
template <class CONTEXT>
string StringSetting(CONTEXT &context, const string &name, const string &otherwise) {
	duckdb::Value value;
	if (!TryGetSetting(context, name, value)) {
		return otherwise;
	}
	return value.ToString();
}

} // namespace skein
