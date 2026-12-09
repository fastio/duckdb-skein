// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/planner/session.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/execution/operator/helper/physical_set.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/extension_install_info.hpp"
#include "duckdb/main/extension_manager.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

#include "skein/settings.hpp"
#include "skein/split/split_scan.hpp"

namespace skein {

using namespace duckdb;

namespace {

// Settings that begin with one of these are node-local.
const char *const NODE_LOCAL_PREFIXES[] = {
    "skein_",     // distribution itself; a worker never distributes further
    "debug_",     // verification and fault injection of the node
    "allocator_", // resources
    "allow_",     // the catalog, which only the initiator talks to
    "iceberg_default_format_version",
    "iceberg_logging_post_body_truncate_limit",
    "iceberg_max_reserved_manifest_entries",
    "iceberg_metadata_log_clock_skew_ms",
    "iceberg_test_force_token_expiry",
    "iceberg_use_metadata_log",
    "iceberg_use_server_side_scan_planning",
    // access control
    "allowed_",             //
    "arrow_",               // client result format
    "autoinstall_",         // extension installation
    "autoload_",            //
    "external_file_cache_", // caches
    "extension_",           //
    "http",                 // how the node reaches object storage
    "s3_",                  //
    "log",                  // logging
    "enable_logging",       //
    "profil",               // profiling
    "enable_profiling",     //
    "enable_progress_bar",  // progress bar
    "progress_bar",         //
    "wal_",                 // storage
    "write_buffer_",        //
    "partitioned_write_",   //
    "index_scan_",          //
    "checkpoint",           //
};

// Node-local settings by name.
const char *const NODE_LOCAL_SETTINGS[] = {
    // resources
    "threads",
    "worker_threads",
    "external_threads",
    "async_threads",
    "pin_threads",
    "memory_limit",
    "max_memory",
    "block_allocator_memory",
    "operator_memory_limit",
    "temp_directory",
    "max_temp_directory_size",
    "temp_file_encryption",
    "streaming_buffer_size",
    "max_streaming_buffer_size",
    "scheduler_process_partial",
    "max_execution_time",
    "read_ahead_depth",
    // paths and access to the outside
    "home_directory",
    "file_search_path",
    "secret_directory",
    "default_secret_storage",
    "ca_cert_file",
    "custom_extension_repository",
    "custom_user_agent",
    "duckdb_api",
    "cache_local_files",
    "force_download",
    "force_download_threshold",
    "auto_fallback_to_full_download",
    "merge_http_secret_into_s3_request",
    "enable_global_s3_configuration",
    "enable_server_cert_verification",
    "redact_http_logs",
    "unsafe_enable_version_guessing",
    "enable_http_metadata_cache",
    "extra_http_headers",
    "enable_curl_server_cert_verification",
    "hf_max_per_page",
    "unsafe_disable_etag_checks",
    "enable_object_cache",
    "enable_external_file_cache",
    "validate_external_file_cache",
    "parquet_metadata_cache",
    // the catalog, which only the initiator talks to
    "iceberg_default_format_version",
    "iceberg_logging_post_body_truncate_limit",
    "iceberg_max_reserved_manifest_entries",
    "iceberg_metadata_log_clock_skew_ms",
    "iceberg_test_force_token_expiry",
    "iceberg_use_metadata_log",
    "iceberg_use_server_side_scan_planning",
    // access control
    "access_mode",
    "enable_external_access",
    "lock_configuration",
    "disabled_filesystems",
    "user",
    "username",
    "password",
    // the plan is already bound and optimized when it is cut
    "enable_optimizer",
    "disabled_optimizers",
    "schema",
    "search_path",
    "current_dialect",
    "active_grammar_extensions",
    "dialect_compatibility_mode",
    "allow_parser_override_extension",
    "catalog_error_max_schemas",
    "explain_output",
    "errors_as_json",
    "show_behavior",
    "warnings_as_errors",
    "tracked_metrics",
    "enabled_log_types",
    "disabled_log_types",
    "produce_arrow_string_view",
    "legacy_metrics_format",
    // storage of the node's own database
    "default_block_size",
    "storage_compatibility_version",
    "storage_block_prefetch",
    "force_compression",
    "disabled_compression_methods",
    "fsync_mode",
    "enable_fsst_vectors",
    "zstd_min_string_length",
    "max_vacuum_tasks",
    "vacuum_rebuild_indexes",
    "initial_column_segment_size",
    "immediate_transaction_mode",
    "current_transaction_invalidation_policy",
    "default_transaction_invalidation_policy",
    "disable_database_invalidation",
    "enable_macro_dependencies",
    "enable_view_dependencies",
    "enable_optimistic_write",
    "auto_checkpoint_skip_wal_threshold",
    "geometry_minimum_shredding_size",
    "variant_minimum_shredding_size",
    "experimental_metadata_reuse",
    "force_column_metadata_reuse",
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
	// what the initiator asks of the workers of its statements, and how the workers of a shuffled aggregate
	// exchange its groups
	if (name == "skein_worker_threads" || name == "skein_worker_memory_limit" ||
	    name == "skein_exchange_buffer_bytes" || name == "skein_exchange_total_buffer_bytes") {
		return false;
	}
#ifdef SKEIN_TESTING
	// (testing) how long a stage that sends a join its build side is held back, which stage throws while it
	// delivers, how long the workers wait for the release of a stage and how often they sample the memory of the
	// statements
	if (name == "skein_test_build_delay_ms" || name == "skein_test_deliver_throws" ||
	    name == "skein_test_worker_filter_wait_ms" || name == "skein_test_memory_sample_ms") {
		return false;
	}
#endif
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

SecretDesc Describe(const KeyValueSecret &secret) {
	SecretDesc desc;
	desc.type = secret.GetType().GetIdentifierName();
	desc.provider = secret.GetProvider().GetIdentifierName();
	desc.name = secret.GetName().GetIdentifierName();
	desc.scopes = secret.GetScope();
	for (auto &option : secret.secret_map) {
		auto name = option.first.GetIdentifierName();
		if (!IsInitiatorOnlyOption(name)) {
			desc.options[name] = option.second;
		}
	}
	for (auto &key : secret.redact_keys) {
		desc.redact_keys.push_back(key.GetIdentifierName());
	}
	return desc;
}

vector<SecretDesc> CaptureSecrets(ClientContext &context, const vector<string> &table_locations) {
	vector<SecretDesc> result;
	auto &manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	duckdb::set<string> types;
	for (auto &entry : manager.AllSecrets(transaction)) {
		types.insert(entry.secret->GetType().GetIdentifierName());
	}
	// (several tables are usually read with the same secret)
	duckdb::set<string> taken;
	for (auto &table_location : table_locations) {
		if (table_location.empty()) {
			continue;
		}
		for (auto &type : types) {
			auto match = manager.LookupSecret(transaction, table_location, type);
			if (!match.HasMatch()) {
				continue;
			}
			auto secret = dynamic_cast<const KeyValueSecret *>(&match.GetSecret());
			if (secret && taken.insert(type + "/" + secret->GetName().GetIdentifierName()).second) {
				result.push_back(Describe(*secret));
			}
		}
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Secrets on a worker
//===--------------------------------------------------------------------===//
// The provider of the secrets a worker registers. httpfs renews a secret that storage refused by creating it again
// through its provider, with the options of its refresh_info; this provider asks the initiator.
constexpr const char *WORKER_SECRET_PROVIDER = "skein_initiator";
// refresh_info of such a secret: the fingerprint of the credentials it was created with
constexpr const char *FINGERPRINT_OPTION = "skein_fingerprint";
// The secret types httpfs renews
const char *const RENEWABLE_SECRET_TYPES[] = {"s3", "r2", "gcs", "aws"};
// Options that hold the credentials themselves
const char *const CREDENTIAL_OPTIONS[] = {"secret", "session_token", "bearer_token"};

bool IsRenewableType(const string &type) {
	for (auto renewable : RENEWABLE_SECRET_TYPES) {
		if (StringUtil::CIEquals(type, renewable)) {
			return true;
		}
	}
	return false;
}

unique_ptr<KeyValueSecret> BuildWorkerSecret(const SecretDesc &desc, bool expired) {
	const bool renewable = IsRenewableType(desc.type);
	auto secret = make_uniq<KeyValueSecret>(desc.scopes, Identifier(desc.type),
	                                        Identifier(renewable ? WORKER_SECRET_PROVIDER : desc.provider),
	                                        Identifier(desc.name));
	for (auto &option : desc.options) {
		secret->secret_map[Identifier(option.first)] = option.second;
	}
	for (auto &key : desc.redact_keys) {
		secret->redact_keys.insert(Identifier(key));
	}
	if (renewable) {
		child_list_t<Value> refresh_info;
		refresh_info.emplace_back(FINGERPRINT_OPTION, Value(SecretFingerprint(desc)));
		secret->secret_map[Identifier("refresh_info")] = Value::STRUCT(std::move(refresh_info));
	}
	if (expired) {
		for (auto option : CREDENTIAL_OPTIONS) {
			auto entry = secret->secret_map.find(Identifier(option));
			if (entry != secret->secret_map.end() && !entry->second.IsNull()) {
				entry->second = Value("expired-" + entry->second.ToString());
			}
		}
	}
	return secret;
}

//! Called by httpfs on a worker, on the thread whose request was refused
unique_ptr<BaseSecret> RenewWorkerSecret(ClientContext &context, CreateSecretInput &input) {
	auto session = WorkerSessionState::Get(context);
	if (!session || !session->secrets) {
		throw InvalidInputException("skein: a secret of provider %s can only be renewed inside a worker session",
		                            WORKER_SECRET_PROVIDER);
	}
	auto fingerprint = input.options.find(FINGERPRINT_OPTION);
	auto renewed =
	    session->secrets->Renew(input.type.GetIdentifierName(), input.name.GetIdentifierName(),
	                            fingerprint == input.options.end() ? string() : fingerprint->second.ToString());
	// The secret keeps the name and the scope it was registered under: that is what the renewal replaces.
	renewed.type = input.type.GetIdentifierName();
	renewed.name = input.name.GetIdentifierName();
	renewed.scopes = input.scope;
	return BuildWorkerSecret(renewed, false);
}

} // namespace

string SecretFingerprint(const SecretDesc &secret) {
	// map: the options are in the order of their names
	string material = secret.type;
	for (auto &option : secret.options) {
		material += '\n' + option.first + '=' + (option.second.IsNull() ? string("<null>") : option.second.ToString());
	}
	return StringUtil::Format("%llx", Hash(material.c_str(), material.size()));
}

void RegisterWorkerSecretProvider(ExtensionLoader &loader) {
	for (auto type : RENEWABLE_SECRET_TYPES) {
		CreateSecretFunction function = {type, Identifier(WORKER_SECRET_PROVIDER), RenewWorkerSecret};
		function.named_parameters[Identifier(FINGERPRINT_OPTION)] = LogicalType::VARCHAR;
		loader.RegisterFunction(function);
	}
}

//===--------------------------------------------------------------------===//
// Secrets on the initiator
//===--------------------------------------------------------------------===//
InitiatorSecrets::InitiatorSecrets(ClientContext &context_p, vector<string> table_locations_p)
    : context(context_p), table_locations(std::move(table_locations_p)) {
}

SecretDesc InitiatorSecrets::Renew(const string &type, const string &name, const string &fingerprint) {
	lock_guard<mutex> guard(lock);
	auto &manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	// The secret of that name among those this session uses for the tables of the sub-query
	auto lookup = [&]() {
		for (auto &table_location : table_locations) {
			auto match = manager.LookupSecret(transaction, table_location, type);
			auto secret = match.HasMatch() ? dynamic_cast<const KeyValueSecret *>(&match.GetSecret()) : nullptr;
			if (secret && (table_locations.size() == 1 || secret->GetName().GetIdentifierName() == name)) {
				return match;
			}
		}
		throw InvalidInputException("skein: the initiator has no %s secret for %s any more", type,
		                            StringUtil::Join(table_locations, ", "));
	};
	auto match = lookup();
	auto &current = match.GetSecret().Cast<KeyValueSecret>();
	auto desc = Describe(current);
	Value refresh_info;
	if (SecretFingerprint(desc) != fingerprint || !current.TryGetValue("refresh_info", refresh_info) ||
	    refresh_info.type().id() != LogicalTypeId::STRUCT) {
		// Renewed since the worker got its copy (by another worker's request or by a request of this node), or
		// a secret that cannot be renewed: then the worker gets what this node has, and fails the way this node
		// would if that is refused too.
		return desc;
	}
	// What httpfs does for a secret of this node: create it again through its provider with its refresh_info.
	CreateSecretInput input;
	input.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	input.persist_type = match.secret_entry->persist_type;
	input.type = current.GetType();
	input.name = current.GetName();
	input.provider = Identifier(current.GetProvider());
	if (input.persist_type != SecretPersistType::TRANSACTION) {
		input.storage_type = Identifier(match.secret_entry->storage_mode);
	}
	input.scope = current.GetScope();
	auto &children = StructValue::GetChildren(refresh_info);
	for (idx_t i = 0; i < children.size(); i++) {
		input.options[StructType::GetChildName(refresh_info.type(), i).GetIdentifierName()] = children[i];
	}
	manager.CreateSecret(context, input);
	return Describe(lookup().GetSecret().Cast<KeyValueSecret>());
}

void ApplySecrets(ClientContext &context, const vector<SecretDesc> &secrets, bool expired) {
	auto &manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	for (auto &desc : secrets) {
		// A transaction secret wins over the node's own secrets of the same scope.
		manager.RegisterSecret(transaction, BuildWorkerSecret(desc, expired), OnCreateConflict::REPLACE_ON_CONFLICT,
		                       SecretPersistType::TRANSACTION);
	}
}

SessionSnapshot CaptureSession(ClientContext &context, const vector<string> &table_locations) {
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
#ifdef SKEIN_TESTING
	auto text = StringSetting(context, "skein_test_session_setting", string());
	if (!text.empty()) {
		auto equals = text.find('=');
		if (equals == string::npos || equals == 0) {
			throw InvalidInputException("skein_test_session_setting must be name=value, not \"%s\"", text);
		}
		result.settings[text.substr(0, equals)] = Value(text.substr(equals + 1));
	}
#endif

	auto &manager = ExtensionManager::Get(context);
	for (auto &name : manager.GetExtensions()) {
		if (manager.ExtensionIsLoaded(name)) {
			result.extensions.push_back({name, ExtensionVersion(manager, name)});
		}
	}
	result.secrets = CaptureSecrets(context, table_locations);
#ifdef SKEIN_TESTING
	result.test_expire_secrets = BoolSetting(context, "skein_test_expire_worker_secrets", false);
#endif
	return result;
}

void ApplySession(Connection &connection, const SessionSnapshot &session) {
	auto &context = *connection.context;
	auto &manager = ExtensionManager::Get(context);
	for (auto &extension : session.extensions) {
		if (!manager.ExtensionIsLoaded(extension.name) &&
		    !ExtensionHelper::TryAutoLoadExtension(context, extension.name)) {
			throw InvalidInputException(
			    "skein: the initiator has loaded the extension \"%s\", which this node does not have and cannot "
			    "load: install it on every node, or run the statement in a session that has not loaded it",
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
#ifndef SKEIN_TESTING
			// (a build with SKEIN_TESTING sends its test settings with the others: a node built without them has
			// none of the hooks they drive, so they are nothing to it)
			if (StringUtil::StartsWith(StringUtil::Lower(entry.first), "skein_test_")) {
				continue;
			}
#endif
			throw InvalidInputException("skein: the initiator sent the setting \"%s\", which this node does not know",
			                            entry.first);
		}
		if (SameValue(current, entry.second)) {
			continue;
		}
		try {
			SetSessionValue(context, entry.first, entry.second);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			if (error.Type() == ExceptionType::INTERRUPT) {
				throw;
			}
			throw InvalidInputException("skein: cannot apply the initiator's setting \"%s\": %s", entry.first,
			                            error.RawMessage());
		}
	}
}

namespace {

//! The settings SetSessionValue changed on a connection
struct ChangedSettings : public ClientContextState {
	static constexpr const char *KEY = "skein_changed_settings";
	duckdb::set<string> names;
};

} // namespace

void SetSessionValue(ClientContext &context, const string &name, const Value &value) {
	// as SET runs it: setting callbacks may look at the catalog
	context.RunFunctionInTransaction(
	    [&]() { PhysicalSet::SetVariable(context, Identifier(name), SetScope::SESSION, value); });
	context.registered_state->GetOrCreate<ChangedSettings>(ChangedSettings::KEY)->names.insert(name);
}

void ResetSessionValue(ClientContext &context, const string &name) {
	auto &config = DBConfig::GetConfig(context);
	auto &user_settings = ClientConfig::GetConfig(context).user_settings;
	Identifier identifier(name);
	auto reset = [&]() {
		auto option = DBConfig::GetOptionByName(identifier);
		if (!option) {
			ExtensionOption extension_option;
			if (!config.TryGetExtensionOption(identifier, extension_option) ||
			    !extension_option.setting_index.IsValid()) {
				return;
			}
			// Unlike RESET, which stores the default in the session: the node's own value applies again
			user_settings.ClearSetting(extension_option.setting_index.GetIndex());
			Value node_value = extension_option.default_value;
			context.TryGetCurrentSetting(identifier, node_value);
			if (extension_option.set_function) {
				extension_option.set_function(context, SetScope::SESSION, node_value);
			}
			if (extension_option.info) {
				extension_option.info->OnSet(context, SetScope::SESSION, node_value, true);
			}
			return;
		}
		if (option->default_value) {
			user_settings.ClearSetting(option->setting_idx.GetIndex());
			if (option->set_callback) {
				Value node_value;
				if (!context.TryGetCurrentSetting(identifier, node_value)) {
					node_value = Value(option->default_value);
				}
				SettingCallbackInfo info(context, SetScope::SESSION);
				info.is_reset = true;
				option->set_callback(info, node_value);
			}
			return;
		}
		if (option->reset_local) {
			option->reset_local(context);
		}
	};
	context.RunFunctionInTransaction(reset);
}

void ResetSessionValues(ClientContext &context) {
	auto changed = context.registered_state->Get<ChangedSettings>(ChangedSettings::KEY);
	if (!changed) {
		return;
	}
	for (auto &name : changed->names) {
		ResetSessionValue(context, name);
	}
	context.registered_state->Remove(ChangedSettings::KEY);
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
	for (auto &entry : CaptureSession(context, {}).settings) {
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
