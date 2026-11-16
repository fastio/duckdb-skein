#include "skein/planner/session.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/extension_install_info.hpp"
#include "duckdb/main/extension_manager.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

namespace skein {

using namespace duckdb;

namespace {

// Settings that begin with one of these are node-local.
const char *const NODE_LOCAL_PREFIXES[] = {
    "skein_",             // distribution itself; a worker never distributes further
    "debug_",             // verification and fault injection of the node
    "allocator_",         // resources
    "allow_",             // the catalog, which only the initiator talks to
    "iceberg_default_format_version", "iceberg_logging_post_body_truncate_limit",
    "iceberg_max_reserved_manifest_entries", "iceberg_metadata_log_clock_skew_ms", "iceberg_test_force_token_expiry",
    "iceberg_use_metadata_log", "iceberg_use_server_side_scan_planning",
    // access control
    "allowed_",           //
    "arrow_",             // client result format
    "autoinstall_",       // extension installation
    "autoload_",          //
    "external_file_cache_", // caches
    "extension_",         //
    "http",               // how the node reaches object storage
    "s3_",                //
    "log",                // logging
    "enable_logging",     //
    "profil",             // profiling
    "enable_profiling",   //
    "enable_progress_bar", // progress bar
    "progress_bar",       //
    "wal_",               // storage
    "write_buffer_",      //
    "partitioned_write_", //
    "index_scan_",        //
    "checkpoint",         //
};

// Node-local settings by name.
const char *const NODE_LOCAL_SETTINGS[] = {
    // resources
    "threads", "worker_threads", "external_threads", "async_threads", "pin_threads", "memory_limit", "max_memory",
    "block_allocator_memory", "operator_memory_limit", "temp_directory", "max_temp_directory_size",
    "temp_file_encryption", "streaming_buffer_size", "max_streaming_buffer_size", "scheduler_process_partial",
    "max_execution_time", "read_ahead_depth",
    // paths and access to the outside
    "home_directory", "file_search_path", "secret_directory", "default_secret_storage", "ca_cert_file",
    "custom_extension_repository", "custom_user_agent", "duckdb_api", "cache_local_files", "force_download",
    "force_download_threshold", "auto_fallback_to_full_download", "merge_http_secret_into_s3_request",
    "enable_global_s3_configuration", "enable_server_cert_verification", "redact_http_logs",
    "unsafe_enable_version_guessing", "enable_http_metadata_cache", "extra_http_headers",
    "enable_curl_server_cert_verification", "hf_max_per_page", "unsafe_disable_etag_checks", "enable_object_cache",
    "enable_external_file_cache", "validate_external_file_cache", "parquet_metadata_cache",
    // the catalog, which only the initiator talks to
    "iceberg_default_format_version", "iceberg_logging_post_body_truncate_limit",
    "iceberg_max_reserved_manifest_entries", "iceberg_metadata_log_clock_skew_ms", "iceberg_test_force_token_expiry",
    "iceberg_use_metadata_log", "iceberg_use_server_side_scan_planning",
    // access control
    "access_mode", "enable_external_access", "lock_configuration", "disabled_filesystems", "user", "username",
    "password",
    // the plan is already bound and optimized when it is cut
    "enable_optimizer", "disabled_optimizers", "schema", "search_path", "current_dialect",
    "active_grammar_extensions", "dialect_compatibility_mode", "allow_parser_override_extension",
    "catalog_error_max_schemas", "explain_output", "errors_as_json", "show_behavior", "warnings_as_errors",
    "tracked_metrics", "enabled_log_types", "disabled_log_types", "produce_arrow_string_view",
    "legacy_metrics_format",
    // storage of the node's own database
    "default_block_size", "storage_compatibility_version", "storage_block_prefetch", "force_compression",
    "disabled_compression_methods", "fsync_mode", "enable_fsst_vectors", "zstd_min_string_length",
    "max_vacuum_tasks", "vacuum_rebuild_indexes", "initial_column_segment_size", "immediate_transaction_mode",
    "current_transaction_invalidation_policy", "default_transaction_invalidation_policy",
    "disable_database_invalidation", "enable_macro_dependencies", "enable_view_dependencies",
    "enable_optimistic_write", "auto_checkpoint_skip_wal_threshold", "geometry_minimum_shredding_size",
    "variant_minimum_shredding_size", "experimental_metadata_reuse", "force_column_metadata_reuse",
    // fixed by the build
    "standard_vector_size",
};

bool SameValue(const Value &a, const Value &b) {
	if (a.IsNull() || b.IsNull()) {
		return a.IsNull() && b.IsNull();
	}
	return a.ToString() == b.ToString();
}

string ExtensionVersion(ExtensionManager &manager, const string &name) {
	auto info = manager.GetExtensionInfo(name);
	if (!info) {
		return string();
	}
	lock_guard<mutex> guard(info->lock);
	return info->install_info ? info->install_info->version : string();
}

} // namespace

bool IsNodeLocalSetting(const string &name_p) {
	auto name = StringUtil::Lower(name_p);
	for (auto prefix : NODE_LOCAL_PREFIXES) {
		if (StringUtil::StartsWith(name, prefix)) {
			return true;
		}
	}
	for (auto setting : NODE_LOCAL_SETTINGS) {
		if (name == setting) {
			return true;
		}
	}
	return false;
}

namespace {

// Options a worker cannot use: refreshing a credential needs the catalog, which only the initiator talks to.
bool IsInitiatorOnlyOption(const string &name) {
	return StringUtil::CIEquals(name, "refresh_info") || StringUtil::CIEquals(name, "refresh");
}

vector<SecretDesc> CaptureSecrets(ClientContext &context, const string &table_location) {
	vector<SecretDesc> result;
	if (table_location.empty()) {
		return result;
	}
	auto &manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	duckdb::set<string> types;
	for (auto &entry : manager.AllSecrets(transaction)) {
		types.insert(entry.secret->GetType().GetIdentifierName());
	}
	for (auto &type : types) {
		auto match = manager.LookupSecret(transaction, table_location, type);
		if (!match.HasMatch()) {
			continue;
		}
		auto secret = dynamic_cast<const KeyValueSecret *>(&match.GetSecret());
		if (!secret) {
			continue;
		}
		SecretDesc desc;
		desc.type = secret->GetType().GetIdentifierName();
		desc.provider = secret->GetProvider().GetIdentifierName();
		desc.name = secret->GetName().GetIdentifierName();
		desc.scopes = secret->GetScope();
		for (auto &option : secret->secret_map) {
			auto name = option.first.GetIdentifierName();
			if (!IsInitiatorOnlyOption(name)) {
				desc.options[name] = option.second;
			}
		}
		for (auto &key : secret->redact_keys) {
			desc.redact_keys.push_back(key.GetIdentifierName());
		}
		result.push_back(std::move(desc));
	}
	return result;
}

} // namespace

void ApplySecrets(ClientContext &context, const vector<SecretDesc> &secrets) {
	auto &manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	for (auto &desc : secrets) {
		auto secret = make_uniq<KeyValueSecret>(desc.scopes, Identifier(desc.type), Identifier(desc.provider),
		                                        Identifier(desc.name));
		for (auto &option : desc.options) {
			secret->secret_map[Identifier(option.first)] = option.second;
		}
		for (auto &key : desc.redact_keys) {
			secret->redact_keys.insert(Identifier(key));
		}
		// A transaction secret wins over the node's own secrets of the same scope.
		manager.RegisterSecret(transaction, std::move(secret), OnCreateConflict::REPLACE_ON_CONFLICT,
		                       SecretPersistType::TRANSACTION);
	}
}

SessionSnapshot CaptureSession(ClientContext &context, const string &table_location) {
	SessionSnapshot result;
	auto &config = DBConfig::GetConfig(context);
	vector<string> names;
	for (auto &option : DBConfig::GetOptions()) {
		if (option.scope != SettingScopeTarget::GLOBAL_ONLY) {
			names.emplace_back(option.name);
		}
	}
	for (auto &entry : config.GetExtensionSettings()) {
		names.push_back(entry.first.GetIdentifierName());
	}
	for (auto &name : names) {
		if (IsNodeLocalSetting(name)) {
			continue;
		}
		Value value;
		if (context.TryGetCurrentSetting(Identifier(name), value)) {
			result.settings[name] = std::move(value);
		}
	}

	auto &manager = ExtensionManager::Get(context);
	for (auto &name : manager.GetExtensions()) {
		if (manager.ExtensionIsLoaded(name)) {
			result.extensions.push_back({name, ExtensionVersion(manager, name)});
		}
	}
	result.secrets = CaptureSecrets(context, table_location);
	return result;
}

void ApplySession(Connection &connection, const SessionSnapshot &session) {
	auto &context = *connection.context;
	auto &manager = ExtensionManager::Get(context);
	for (auto &extension : session.extensions) {
		if (!manager.ExtensionIsLoaded(extension.name) &&
		    !ExtensionHelper::TryAutoLoadExtension(context, extension.name)) {
			throw InvalidInputException("skein: the initiator has loaded the extension \"%s\", which this node cannot load",
			                            extension.name);
		}
		auto version = ExtensionVersion(manager, extension.name);
		if (version != extension.version) {
			throw InvalidInputException("skein: extension \"%s\" is version \"%s\" on the initiator and \"%s\" here",
			                            extension.name, extension.version, version);
		}
	}
	// Extensions first: they register settings.
	for (auto &entry : session.settings) {
		Value current;
		if (!context.TryGetCurrentSetting(Identifier(entry.first), current)) {
			throw InvalidInputException("skein: the initiator sent the setting \"%s\", which this node does not know",
			                            entry.first);
		}
		if (SameValue(current, entry.second)) {
			continue;
		}
		auto result = connection.Query("SET SESSION \"" + entry.first + "\" = " + entry.second.ToSQLString());
		if (result->HasError()) {
			throw InvalidInputException("skein: cannot apply the initiator's setting \"%s\": %s", entry.first,
			                            result->GetErrorObject().RawMessage());
		}
	}
}

//===--------------------------------------------------------------------===//
// skein_session_settings()
//===--------------------------------------------------------------------===//
namespace {

struct SessionSettingsState : public GlobalTableFunctionState {
	vector<std::pair<string, Value>> settings;
	idx_t next = 0;
};

unique_ptr<FunctionData> SessionSettingsBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                             vector<Identifier> &names) {
	names.emplace_back("name");
	types.push_back(LogicalType::VARCHAR);
	names.emplace_back("value");
	types.push_back(LogicalType::VARCHAR);
	return make_uniq<TableFunctionData>();
}

unique_ptr<GlobalTableFunctionState> SessionSettingsInit(ClientContext &context, TableFunctionInitInput &) {
	auto state = make_uniq<SessionSettingsState>();
	for (auto &entry : CaptureSession(context, string()).settings) {
		state->settings.emplace_back(entry.first, entry.second);
	}
	return std::move(state);
}

void SessionSettingsFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<SessionSettingsState>();
	idx_t count = 0;
	for (; state.next < state.settings.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		auto &setting = state.settings[state.next];
		output.data[0].SetValue(count, Value(setting.first));
		output.data[1].SetValue(count, setting.second.IsNull() ? Value(LogicalType::VARCHAR)
		                                                       : Value(setting.second.ToString()));
	}
	output.SetChildCardinality(count);
}

} // namespace

TableFunction GetSessionSettingsFunction() {
	return TableFunction("skein_session_settings", {}, SessionSettingsFunction, SessionSettingsBind,
	                     SessionSettingsInit);
}

} // namespace skein
