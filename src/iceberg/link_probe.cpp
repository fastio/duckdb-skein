#include "skein/iceberg/link_probe.hpp"

#include "core/metadata/iceberg_table_metadata.hpp"
#include "execution/scan/iceberg_task_executor.hpp"
#include "function/scan_planning/iceberg_scan_task_codec.hpp"

namespace skein {

using namespace duckdb;

// Never called: forces the executor's constructor, Read and the codec's decoders into the link, so a missing
// symbol fails the build instead of the first query that uses them.
unique_ptr<IcebergTaskExecutor> IcebergLinkProbeExecutor(ClientContext &context, const string &metadata_text,
                                                         int32_t schema_id, const Value &snapshot_id,
                                                         const Value &task, const LogicalType &task_type) {
	vector<LogicalType> types;
	vector<Identifier> names;
	auto layout = IcebergScanTaskCodec::BindInput(task_type, types, names);
	auto metadata = IcebergScanTaskCodec::ReadMetadata(metadata_text, schema_id, snapshot_id, layout.schema_type);
	auto execution = make_shared_ptr<IcebergTaskExecutionContext>(std::move(metadata), schema_id);
	vector<IcebergFileScanTask> tasks;
	tasks.push_back(IcebergScanTaskCodec::ReadTask(task, layout, execution->metadata, execution->schema));
	TableFilterSet filters;
	return make_uniq<IcebergTaskExecutor>(context, std::move(execution), std::move(tasks), vector<ColumnIndex>(),
	                                      filters, nullptr);
}

std::string IcebergLinkProbe() {
	return "iceberg delete file descriptor: " + IcebergScanTaskCodec::DeleteFileType().ToString();
}

} // namespace skein
