// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "duckdb/planner/operator/logical_get.hpp"
#include "skein/errors.hpp"
#include "skein/settings.hpp"
#include "skein/iceberg/backend.hpp"
#include "skein/iceberg/iceberg_cluster.hpp"
#include "skein/planner/cascades.hpp"
#include "skein/planner/stages.hpp"
#include "skein/planner/plan_helpers.hpp"
#include "skein/split/file_scan.hpp"

namespace skein {

using namespace duckdb; // NOLINT

namespace {

//! "db.orders" and "s3://lake/db/orders/" are the table "orders"; the files "orders_0.parquet" and
//! "orders_1.parquet" are too. The name the statistics hints know a table by.
string LastComponent(string text) {
	while (!text.empty() && text.back() == '/') {
		text.pop_back();
	}
	auto cut = text.find_last_of("/.");
	return cut == string::npos ? text : text.substr(cut + 1);
}

string TableOfFile(const string &path) {
	auto slash = path.find_last_of('/');
	string name = slash == string::npos ? path : path.substr(slash + 1);
	auto dot = name.find('.');
	if (dot != string::npos) {
		name.resize(dot);
	}
	// (the number of a part)
	idx_t end = name.size();
	while (end > 0 && name[end - 1] >= '0' && name[end - 1] <= '9') {
		end--;
	}
	if (end < name.size() && end > 1 && (name[end - 1] == '_' || name[end - 1] == '-')) {
		name.resize(end - 1);
	}
	return name;
}

//! The name of a scan the workers read the splits of, and the rows of its table when its metadata has them
string ScanTableName(const LogicalGet &get, optional_idx &total_rows) {
	auto table = IcebergClusterTableOf(get);
	if (table) {
		if (!table->HasSnapshot()) {
			total_rows = 0;
		} else {
			auto total = table->SnapshotMetric(IcebergSnapshotMetric::TOTAL_RECORDS);
			if (total && *total >= 0) {
				total_rows = NumericCast<idx_t>(*total);
			}
		}
		return LastComponent(table->input);
	}
	auto source = MakeFileScanSource(get);
	return source && !source->files.empty() ? TableOfFile(source->files[0].path) : get.GetName();
}

//! The name the table has for the column that the scan returns at `position`; empty for a column that is none of
//! the table (a row id)
string ColumnOfTable(const LogicalGet &get, idx_t position) {
	auto &column_ids = get.GetColumnIds();
	if (position >= column_ids.size() || column_ids[position].IsVirtualColumn()) {
		return string();
	}
	const auto index = column_ids[position].GetPrimaryIndex();
	return index < get.names.size() ? get.names[index].GetIdentifierName() : string();
}

} // namespace

string BucketHashName(const IcebergBucketColumn &bucket, idx_t count) {
	if (bucket.identity) {
		return "iceberg_identity:" + bucket.type.ToString();
	}
	return "iceberg_bucket[" + std::to_string(count) + "]:" + bucket.type.ToString();
}

void Ingestion::FoldReadBuckets() {
	auto gcd = [](idx_t a, idx_t b) {
		while (b != 0) {
			auto rest = a % b;
			a = b;
			b = rest;
		}
		return a;
	};
	for (auto step : bucket_reads) {
		for (auto &column : read_buckets[step->origin]) {
			auto &bucket = column.second;
			if (bucket.identity) {
				continue;
			}
			for (auto other_step : bucket_reads) {
				for (auto &other : read_buckets[other_step->origin]) {
					if (other.second.identity || other.second.type != bucket.type) {
						continue;
					}
					// hash % count % divisor = hash % divisor: the buckets of both tables, taken modulo a divisor
					// of both counts, are those of a table with that many
					const auto divisor = gcd(bucket.count, other.second.count);
					if (divisor < 2 || divisor == bucket.count) {
						continue;
					}
					const auto hash = BucketHashName(bucket, divisor);
					bool known = false;
					for (idx_t i = 0; i < step->read.bucket_columns.size(); i++) {
						known = known ||
						        (step->read.bucket_columns[i] == column.first && step->read.bucket_hashes[i] == hash);
					}
					if (known) {
						continue;
					}
					step->read.bucket_columns.push_back(column.first);
					step->read.bucket_hashes.push_back(hash);
					if (std::find(bucket_hashes.begin(), bucket_hashes.end(), hash) == bucket_hashes.end()) {
						bucket_hashes.push_back(hash);
					}
				}
			}
		}
	}
}

void Ingestion::SetReadBuckets(LogicalOperator &op, cascades::Step &step) {
	auto &get = op.Cast<LogicalGet>();
	auto table = BoolSetting(context, "skein_iceberg_bucket_distribution", true) ? IcebergClusterTableOf(get) : nullptr;
	if (!table || !table->HasSnapshot()) {
		return;
	}
	auto bindings = op.GetColumnBindings();
	for (auto &bucket : table->BucketColumns()) {
		for (idx_t i = 0; i < step.output_header.size() && i < bindings.size(); i++) {
			if (!StringUtil::CIEquals(ColumnOfTable(get, bindings[i].column_index.GetIndex()), bucket.column)) {
				continue;
			}
			// Tables with as many buckets of a column of the same type have equal values in the same bucket
			const auto hash = BucketHashName(bucket, bucket.count);
			if (std::find(bucket_reads.begin(), bucket_reads.end(), &step) == bucket_reads.end()) {
				bucket_reads.push_back(&step);
			}
			step.read.bucket_columns.push_back(step.output_header[i].name);
			step.read.bucket_hashes.push_back(hash);
			read_buckets[step.origin].emplace_back(step.output_header[i].name, bucket);
			if (std::find(bucket_hashes.begin(), bucket_hashes.end(), hash) == bucket_hashes.end()) {
				bucket_hashes.push_back(hash);
			}
			break;
		}
	}
}

void Ingestion::SetReadStatistics(LogicalOperator &op, cascades::Step &step) {
	auto &get = op.Cast<LogicalGet>();
	optional_idx total_rows;
	step.read.table = ScanTableName(get, total_rows);
	step.description = step.read.table + (get.table_filters.HasFilters() ? " (filtered)" : "");

	// The rows of the table, and those the scan returns: what DuckDB expects of it, which has the filters that
	// were pushed into it
	double table_rows = total_rows.IsValid() ? static_cast<double>(total_rows.GetIndex())
	                                         : static_cast<double>(get.EstimateSourceCardinality(context));
	double rows = op.has_estimated_cardinality ? static_cast<double>(op.estimated_cardinality) : table_rows;
	if (total_rows.IsValid() && !get.table_filters.HasFilters()) {
		rows = table_rows;
	}
	// Filters that keep every row by what the file states (IS NOT NULL of a join key without nulls): DuckDB, which
	// has no statistics of a scan of several files, took a fifth of the rows for them
	if (rows < table_rows && !BoolSetting(context, "skein_test_no_stand_in_counts", false)) {
		if (ParquetFiltersKeepAll(context, get)) {
			rows = table_rows;
		} else {
			// Ranges, which DuckDB takes a fifth for as well: the part of the values of the file that lies in them
			auto kept = ParquetRangeFiltersKeep(context, get, rows / table_rows);
			if (kept) {
				rows = MaxValue(1.0, table_rows * *kept);
			}
		}
	}
	table_rows = MaxValue(table_rows, rows);

	// A hint of the rows stands for the table (the tests plan for tables far larger than their files): the scan
	// returns of them what it was expected to return of the files
	auto hinted_rows = hints.GetCardinality(step.read.table);
	if (hinted_rows.HasValue()) {
		const double kept = table_rows > 0 ? rows / table_rows : 1.0;
		table_rows = static_cast<double>(*hinted_rows);
		rows = table_rows * kept;
	}

	cascades::ExpressionStatistics statistics;
	statistics.estimated_row_count = rows;
	statistics.min_row_count = 0;
	statistics.max_row_count = table_rows;

	// The distinct counts a writer left with the snapshot of an Iceberg table. A statement that only this node
	// can plan is planned without them when they cannot be read.
	case_insensitive_map_t<idx_t> table_distinct_counts;
	auto table = BoolSetting(context, "skein_iceberg_distinct_counts", true) ? IcebergClusterTableOf(get) : nullptr;
	if (table) {
		try {
			table_distinct_counts = table->DistinctCounts(context);
		} catch (std::exception &ex) {
			RethrowIfFatal(ex);
			planning.Note("no-distinct-counts", step.read.table + ": " + ErrorData(ex).RawMessage());
		}
	}

	// The widths: those of the types, scaled to a hint of the width of a row; a hint of a column before that
	auto bindings = op.GetColumnBindings();
	auto &column_ids = get.GetColumnIds();
	const bool value_spans = BoolSetting(context, "skein_parquet_value_spans", DEFAULT_PARQUET_VALUE_SPANS) &&
	                         !BoolSetting(context, "skein_test_no_stand_in_counts", false);
	double type_width_sum = 0;
	for (auto &column : step.output_header) {
		type_width_sum += column.default_width;
	}
	auto row_bytes = hints.GetAvgRowBytes(step.read.table);
	const double scale = row_bytes.HasValue() && type_width_sum > 0 ? *row_bytes / type_width_sum : 1.0;
	for (idx_t i = 0; i < step.output_header.size(); i++) {
		auto &column = step.output_header[i];
		auto &column_statistics = statistics.column_statistics[column.name];
		column_statistics.avg_bytes = column.default_width * scale;
		auto name = ColumnOfTable(get, bindings[i].column_index.GetIndex());
		if (name.empty()) {
			continue;
		}
		display_names[column.name] = name;
		auto column_bytes = hints.GetAvgColumnBytes(step.read.table, name);
		if (column_bytes.HasValue()) {
			column_statistics.avg_bytes = *column_bytes;
		}
		// The distinct counts: a hint, or what the statistics file of the snapshot states. Of rows that a filter
		// of the scan leaves there are no more values than rows.
		auto distinct_values = hints.GetNumberOfDistinctValues(step.read.table, name);
		auto counted = table_distinct_counts.find(name);
		if (distinct_values.HasValue()) {
			column_statistics.num_distinct_values =
			    MinValue<uint64_t>(*distinct_values, cascades::ToUInt64Saturating(rows));
		} else if (counted != table_distinct_counts.end() && counted->second > 0) {
			column_statistics.num_distinct_values =
			    MaxValue<uint64_t>(1, MinValue<uint64_t>(counted->second, cascades::ToUInt64Saturating(rows)));
		} else if (!has_hints && value_spans) {
			// Nobody counted: a column of whole numbers or dates has no more values than lie between its least
			// and its largest, which the files state. Close for the keys that number rows, a bound for others.
			auto span =
			    ParquetValueSpan(context, get, column_ids[bindings[i].column_index.GetIndex()].GetPrimaryIndex());
			if (span.IsValid()) {
				column_statistics.num_distinct_values = MaxValue<uint64_t>(
				    1, MinValue<uint64_t>(span.GetIndex(), cascades::ToUInt64Saturating(table_rows)));
			}
		}
	}
	statistics.estimated_bytes_per_row = cascades::EstimateRowWidth(step.output_header, statistics.column_statistics);

	// What the scan reads: the files that are left after pruning, decoded. With hinted rows the files say
	// nothing, and the scan reads the rows of the table.
	auto file_bytes = hinted_rows.HasValue() || has_hints ? optional_idx() : ScanFileBytes(planning, get);
	if (file_bytes.IsValid()) {
		statistics.physical_read_bytes =
		    static_cast<double>(SaturatingMultiply(file_bytes.GetIndex(), FILE_DECODE_FACTOR));
	} else {
		statistics.physical_read_bytes = table_rows * statistics.estimated_bytes_per_row;
	}
	leaf_statistics[step.origin] = std::move(statistics);
}

} // namespace skein
