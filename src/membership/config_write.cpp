// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Writing the configuration of the cluster (etcd_config.hpp) from SQL
//
// A statement with ON CLUSTER after the name of what it creates or drops (a view, a macro, a secret, an attached
// catalog, a loaded extension) is no statement of this node: it becomes the key of the configuration that says so,
// written to etcd with the next generation in one transaction, and the statement waits until every node of the
// cluster applied that generation. skein_on_cluster('<statement>') is the same as a function. Settings are written
// by skein_config_set and skein_config_reset, and the whole configuration by skein_config_import, as
// skein_config_export gives it.
//
// etcd is written as the user of the session's secret of type skein_etcd; the node's own user is one that may
// only read the configuration. A node that reaches etcd without a user writes without one too.
//===----------------------------------------------------------------------===//

#include "skein/cascades/json.hpp"
#include "skein/membership/etcd.hpp"
#include "skein/membership/etcd_config.hpp"
#include "skein/settings.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/create_secret_info.hpp"
#include "duckdb/parser/parsed_data/detach_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/parsed_data/load_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parser_extension.hpp"
#include "duckdb/parser/statement/attach_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/detach_statement.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/parser/statement/load_statement.hpp"

#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;
using cascades::JsonValue;
using cascades::JsonWriter;

namespace {

constexpr const char *ETCD_SECRET_TYPE = "skein_etcd";
constexpr idx_t DEFAULT_ON_CLUSTER_TIMEOUT_MS = 180000;

//===--------------------------------------------------------------------===//
// Who writes
//===--------------------------------------------------------------------===//
struct Writer {
	shared_ptr<EtcdMembership> membership;
	bool own_credentials = false;
	string user;
	string password;
};

Writer GetWriter(ClientContext &context) {
	Writer writer;
	writer.membership = EtcdMembership::Get(*context.db);
	if (!writer.membership || !writer.membership->Config()) {
		throw InvalidInputException("skein: this process has no configuration in etcd to write to: set "
		                            "skein_etcd_config_prefix and skein_etcd_endpoints");
	}
	auto match = SecretManager::Get(context).LookupSecret(CatalogTransaction::GetSystemCatalogTransaction(context),
	                                                      string(), ETCD_SECRET_TYPE);
	if (match.HasMatch()) {
		auto &secret = dynamic_cast<const KeyValueSecret &>(match.GetSecret());
		Value value;
		writer.own_credentials = true;
		writer.user = secret.TryGetValue("user", value) && !value.IsNull() ? value.ToString() : string();
		writer.password = secret.TryGetValue("password", value) && !value.IsNull() ? value.ToString() : string();
	} else if (writer.membership->HasUser()) {
		throw InvalidInputException(
		    "skein: the configuration is written as a user of etcd that may write it, which the node's own "
		    "(skein_etcd_user) is not to be: CREATE SECRET (TYPE skein_etcd, USER '...', PASSWORD '...') in this "
		    "session");
	}
	return writer;
}

ConfigWritten Write(const Writer &writer, const vector<ConfigChange> &changes, const string &expect, bool replace) {
	return writer.membership->WriteConfig(changes, expect, replace, writer.own_credentials, writer.user,
	                                      writer.password);
}

unique_ptr<BaseSecret> CreateEtcdSecret(ClientContext &, CreateSecretInput &input) {
	auto secret = make_uniq<KeyValueSecret>(input.scope, input.type, input.provider, input.name);
	secret->TrySetValue("user", input);
	secret->TrySetValue("password", input);
	secret->redact_keys = {"password"};
	return std::move(secret);
}

//===--------------------------------------------------------------------===//
// A statement as keys of the configuration
//===--------------------------------------------------------------------===//
//! What an option of CREATE SECRET or ATTACH says, as JSON: a string, a number, a boolean, or a list of strings
void WriteOption(JsonWriter &writer, const string &option, const ParsedExpression &expression) {
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::CONSTANT: {
		auto &literal = expression.Cast<ConstantExpression>().GetLiteral();
		switch (literal.kind) {
		case LiteralKind::BOOLEAN:
			writer.Boolean(BooleanValue::Get(literal.ToValue()));
			return;
		case LiteralKind::STRING:
			writer.String(literal.text);
			return;
		case LiteralKind::INTEGER:
		case LiteralKind::NUMERIC:
			writer.Number(literal.ToValue().GetValue<double>());
			return;
		default:
			break;
		}
		break;
	}
	case ExpressionClass::COLUMN_REF:
		// a bare word, as in TYPE s3
		writer.String(expression.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		return;
	case ExpressionClass::FUNCTION: {
		auto &function = expression.Cast<FunctionExpression>();
		if (StringUtil::Lower(function.FunctionName().GetIdentifierName()) != "list_value") {
			break;
		}
		writer.BeginArray();
		for (auto &argument : function.GetArguments()) {
			auto &child = argument.GetExpression();
			if (child.GetExpressionClass() != ExpressionClass::CONSTANT ||
			    child.Cast<ConstantExpression>().GetLiteral().kind != LiteralKind::STRING) {
				throw InvalidInputException("skein: option %s: a list of the configuration holds only strings", option);
			}
			writer.String(child.Cast<ConstantExpression>().GetLiteral().text);
		}
		writer.EndArray();
		return;
	}
	default:
		break;
	}
	throw InvalidInputException("skein: option %s is to be a string, a number, a boolean or a list of strings: the "
	                            "configuration holds what it says, not an expression",
	                            option);
}

string OptionText(const string &option, const ParsedExpression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		return expression.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
	}
	if (expression.GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto &literal = expression.Cast<ConstantExpression>().GetLiteral();
		if (literal.kind == LiteralKind::STRING) {
			return literal.text;
		}
	}
	throw InvalidInputException("skein: %s is to be a name or a string", option);
}

//! What a statement with ON CLUSTER changes
struct Translated {
	vector<ConfigChange> changes;
	//! To be tried on this node before it is written: created in a transaction that is rolled back
	bool try_here = false;
};

const char *const ON_CLUSTER_TAKES =
    "ON CLUSTER takes what every node keeps for itself: CREATE and DROP of a VIEW, a MACRO or a SECRET, ATTACH, DETACH "
    "and LOAD. A table of a catalog is created once, without it, and is there for every node; a setting is written "
    "with skein_config_set";

Translated Translate(ClientContext &context, const string &sql) {
	Parser parser(context);
	parser.ParseQuery(sql);
	if (parser.statements.size() != 1) {
		throw InvalidInputException("skein: ON CLUSTER is of one statement");
	}
	Translated result;
	ConfigChange change;
	auto &statement = *parser.statements[0];
	switch (statement.type) {
	case StatementType::CREATE_STATEMENT: {
		auto &info = *statement.Cast<CreateStatement>().info;
		if (info.type == CatalogType::SECRET_ENTRY) {
			auto &secret = info.Cast<CreateSecretInfo>();
			auto name = secret.GetSecretName().GetIdentifierName();
			if (name.empty()) {
				throw InvalidInputException(
				    "skein: a secret of the cluster has a name: CREATE SECRET <name> ON CLUSTER "
				    "(...)");
			}
			CheckConfigName(name);
			if (!secret.type) {
				throw InvalidInputException("skein: the secret has no TYPE");
			}
			JsonWriter writer;
			writer.BeginObject();
			writer.Key("type");
			writer.String(OptionText("TYPE", *secret.type));
			writer.Key("options");
			writer.BeginObject();
			if (secret.provider) {
				writer.Key("provider");
				writer.String(OptionText("PROVIDER", *secret.provider));
			}
			if (secret.scope) {
				writer.Key("scope");
				WriteOption(writer, "SCOPE", *secret.scope);
			}
			for (auto &option : secret.options) {
				CheckConfigName(option.first);
				writer.Key(StringUtil::Lower(option.first));
				WriteOption(writer, option.first, *option.second);
			}
			writer.EndObject();
			writer.EndObject();
			change.key = "secrets/" + name;
			change.value = writer.Text();
			break;
		}
		if (info.type != CatalogType::VIEW_ENTRY && info.type != CatalogType::MACRO_ENTRY &&
		    info.type != CatalogType::TABLE_MACRO_ENTRY) {
			throw InvalidInputException("skein: %s", ON_CLUSTER_TAKES);
		}
		change.key = ConfigObjectKey(context, sql);
		JsonWriter writer;
		writer.BeginObject();
		writer.Key("sql");
		writer.String(sql);
		writer.EndObject();
		change.value = writer.Text();
		result.try_here = true;
		break;
	}
	case StatementType::DROP_STATEMENT: {
		auto &info = *statement.Cast<DropStatement>().info;
		auto &qualified = info.GetQualifiedName();
		auto name = qualified.Name().GetIdentifierName();
		switch (info.type) {
		case CatalogType::VIEW_ENTRY:
		case CatalogType::MACRO_ENTRY:
		case CatalogType::TABLE_MACRO_ENTRY: {
			auto catalog = qualified.Catalog().GetIdentifierName();
			if (!catalog.empty() && catalog != INVALID_CATALOG) {
				throw InvalidInputException("skein: objects of the configuration are in the default database, not in "
				                            "%s",
				                            catalog);
			}
			auto schema = qualified.Schema().GetIdentifierName();
			if (schema.empty() || schema == INVALID_SCHEMA) {
				schema = DEFAULT_SCHEMA;
			}
			change.key = "objects/" + StringUtil::Lower(schema + "." + name);
			break;
		}
		case CatalogType::SECRET_ENTRY:
			CheckConfigName(name);
			change.key = "secrets/" + name;
			break;
		default:
			throw InvalidInputException("skein: %s", ON_CLUSTER_TAKES);
		}
		change.remove = true;
		change.has_to_exist = info.if_not_found == OnEntryNotFound::THROW_EXCEPTION;
		break;
	}
	case StatementType::ATTACH_STATEMENT: {
		auto &info = *statement.Cast<AttachStatement>().info;
		auto name = info.name.GetIdentifierName();
		if (name.empty()) {
			throw InvalidInputException(
			    "skein: a catalog of the cluster has a name: ATTACH '...' AS <name> ON CLUSTER");
		}
		CheckConfigName(name);
		auto path = info.path;
		if (path.empty() && info.parsed_path) {
			path = OptionText("the path", *info.parsed_path);
		}
		JsonWriter writer;
		writer.BeginObject();
		writer.Key("path");
		writer.String(path);
		writer.Key("options");
		writer.BeginObject();
		for (auto &option : info.parsed_options) {
			CheckConfigName(option.first);
			writer.Key(StringUtil::Lower(option.first));
			WriteOption(writer, option.first, *option.second);
		}
		writer.EndObject();
		writer.EndObject();
		change.key = "catalogs/" + name;
		change.value = writer.Text();
		break;
	}
	case StatementType::DETACH_STATEMENT: {
		auto &info = *statement.Cast<DetachStatement>().info;
		auto name = info.name.GetIdentifierName();
		CheckConfigName(name);
		change.key = "catalogs/" + name;
		change.remove = true;
		change.has_to_exist = info.if_not_found == OnEntryNotFound::THROW_EXCEPTION;
		break;
	}
	case StatementType::LOAD_STATEMENT: {
		auto &info = *statement.Cast<LoadStatement>().info;
		if (info.load_type != LoadType::LOAD) {
			throw InvalidInputException("skein: LOAD ... ON CLUSTER loads an extension the nodes have; it is not "
			                            "installed by it: put it in the nodes' image");
		}
		CheckConfigName(info.filename);
		change.key = "extensions/" + info.filename;
		change.value = "{}";
		break;
	}
	default:
		throw InvalidInputException("skein: %s", ON_CLUSTER_TAKES);
	}
	result.changes.push_back(std::move(change));
	return result;
}

//! Creates what `sql` says in a transaction of a connection of its own, and rolls it back: what it reads is
//! there, on this node at least
void TryHere(ClientContext &context, const string &sql) {
	Connection con(*context.db);
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery(sql);
	auto &info = *parser.statements[0]->Cast<CreateStatement>().info;
	info.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	auto result = con.Query(std::move(parser.statements[0]));
	string error = result->HasError() ? result->GetError() : string();
	result.reset();
	con.Rollback();
	if (!error.empty()) {
		throw InvalidInputException("skein: it does not work on this node, and is not written: %s", error);
	}
}

//===--------------------------------------------------------------------===//
// Waiting for the nodes
//===--------------------------------------------------------------------===//
struct NodeOutcome {
	string node;
	string address;
	//! applied, failed, timeout, unconfigured
	string status;
	string error;
};

bool AtLeast(const string &revision, const string &target) {
	if (revision.empty() || revision.find_first_not_of("0123456789") != string::npos) {
		return false;
	}
	return revision.size() != target.size() ? revision.size() > target.size() : revision >= target;
}

//! Waits until every node that is registered says in its key that it applied the generation written at
//! `written.revision`, for skein_on_cluster_timeout_ms at most. The nodes are those of the moment: one that leaves
//! meanwhile is not waited for, one that joins applies the configuration before it serves.
vector<NodeOutcome> WaitForNodes(ClientContext &context, EtcdMembership &membership, const ConfigWritten &written,
                                 const vector<ConfigChange> &changes) {
	using Clock = std::chrono::steady_clock;
	const auto deadline = Clock::now() + std::chrono::milliseconds(UBigIntSetting(
	                                         context, "skein_on_cluster_timeout_ms", DEFAULT_ON_CLUSTER_TIMEOUT_MS));
	vector<NodeOutcome> outcomes;
	while (true) {
		outcomes.clear();
		bool waiting = false;
		const bool late = Clock::now() >= deadline;
		for (auto &member : membership.Members()) {
			NodeOutcome outcome;
			outcome.node = member.node_id;
			outcome.address = member.address;
			if (!member.has_config) {
				outcome.status = "unconfigured";
				outcome.error =
				    "the node applies no configuration from etcd (skein_etcd_config_prefix is not set on it)";
			} else if (!AtLeast(member.config_revision, written.revision)) {
				outcome.status = "timeout";
				outcome.error = "still at generation " +
				                (member.config_generation.empty() ? string("(none)") : member.config_generation);
				waiting = true;
			} else {
				outcome.status = "applied";
				for (auto &change : changes) {
					for (auto &failed : member.config_errors) {
						if (failed.first == change.key) {
							outcome.status = "failed";
							outcome.error = failed.second;
						}
					}
				}
			}
			outcomes.push_back(std::move(outcome));
		}
		if (!waiting || late) {
			return outcomes;
		}
		context.InterruptCheck();
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
	}
}

//===--------------------------------------------------------------------===//
// Table functions
//===--------------------------------------------------------------------===//
struct RowsState : public GlobalTableFunctionState {
	vector<vector<Value>> rows;
	idx_t next = 0;
};

void RowsFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &rows = data.global_state->Cast<RowsState>();
	idx_t count = 0;
	for (; rows.next < rows.rows.size() && count < STANDARD_VECTOR_SIZE; rows.next++, count++) {
		for (idx_t column = 0; column < output.ColumnCount(); column++) {
			output.data[column].SetValue(count, rows.rows[rows.next][column]);
		}
	}
	output.SetChildCardinality(count);
}

Value Text(const string &text) {
	return text.empty() ? Value(LogicalType::VARCHAR) : Value(text);
}

//! The arguments of a function that writes: what it is called with, kept from the bind for when it runs
struct WriteData : public TableFunctionData {
	vector<string> arguments;
	string node;
	string expect;
};

string Argument(const Value &value, const char *what) {
	if (value.IsNull()) {
		throw InvalidInputException("skein: %s is NULL", what);
	}
	return value.ToString();
}

unique_ptr<FunctionData> WriteBind(TableFunctionBindInput &input, const vector<const char *> &arguments,
                                   const child_list_t<LogicalType> &columns, vector<LogicalType> &types,
                                   vector<Identifier> &names) {
	auto data = make_uniq<WriteData>();
	for (idx_t i = 0; i < arguments.size(); i++) {
		data->arguments.push_back(Argument(input.inputs[i], arguments[i]));
	}
	for (auto &named : input.named_parameters) {
		if (named.second.IsNull()) {
			continue;
		}
		const auto &keyword = named.first.GetIdentifierName();
		if (keyword == "node") {
			data->node = named.second.ToString();
		} else if (keyword == "expect") {
			data->expect = named.second.ToString();
		}
	}
	for (auto &column : columns) {
		names.emplace_back(column.first);
		types.push_back(column.second);
	}
	return std::move(data);
}

//! settings/<name>, or node/<node>/settings/<name>
string SettingKey(const string &name, const string &node) {
	CheckConfigName(name);
	if (IsBootstrapSetting(name)) {
		throw InvalidInputException("skein: %s is set where a node starts, never by the configuration", name);
	}
	if (node.empty()) {
		return "settings/" + StringUtil::Lower(name);
	}
	if (node.find('/') != string::npos) {
		throw InvalidInputException("skein: \"%s\" is no name of a node", node);
	}
	return "node/" + node + "/settings/" + StringUtil::Lower(name);
}

unique_ptr<FunctionData> ConfigSetBind(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                       vector<Identifier> &names) {
	return WriteBind(input, {"the setting", "its value"}, {{"generation", LogicalType::VARCHAR}}, types, names);
}

unique_ptr<GlobalTableFunctionState> ConfigSetInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &data = input.bind_data->Cast<WriteData>();
	auto writer = GetWriter(context);
	const auto &name = data.arguments[0];
	const auto &value = data.arguments[1];
	ConfigChange change;
	change.key = SettingKey(name, data.node);
	// the setting is one this node knows, and takes the value
	{
		Connection con(*context.db);
		auto literal = KeywordHelper::WriteQuotedAndEscaped(value, '\'');
		auto known = con.Query("SELECT input_type FROM duckdb_settings() WHERE name = " +
		                       KeywordHelper::WriteQuotedAndEscaped(StringUtil::Lower(name), '\''));
		if (known->HasError()) {
			throw InvalidInputException(known->GetError());
		}
		auto chunk = known->Fetch();
		if (!chunk || chunk->size() == 0) {
			throw InvalidInputException("skein: this node knows no setting %s, and it is not written", name);
		}
		auto type = chunk->GetValue(0, 0).ToString();
		auto cast = con.Query("SELECT CAST(" + literal + " AS " + type + ")");
		if (cast->HasError()) {
			throw InvalidInputException("skein: %s takes a %s, which '%s' is not: it is not written", name, type,
			                            value);
		}
	}
	JsonWriter json;
	json.BeginObject();
	json.Key("value");
	json.String(value);
	json.EndObject();
	change.value = json.Text();
	auto rows = make_uniq<RowsState>();
	rows->rows.push_back({Value(Write(writer, {change}, data.expect, false).generation)});
	return std::move(rows);
}

unique_ptr<FunctionData> ConfigResetBind(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                         vector<Identifier> &names) {
	return WriteBind(input, {"the setting"}, {{"generation", LogicalType::VARCHAR}}, types, names);
}

unique_ptr<GlobalTableFunctionState> ConfigResetInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &data = input.bind_data->Cast<WriteData>();
	auto writer = GetWriter(context);
	ConfigChange change;
	change.key = SettingKey(data.arguments[0], data.node);
	change.remove = true;
	change.has_to_exist = true;
	auto rows = make_uniq<RowsState>();
	rows->rows.push_back({Value(Write(writer, {change}, data.expect, false).generation)});
	return std::move(rows);
}

unique_ptr<FunctionData> ConfigImportBind(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                          vector<Identifier> &names) {
	return WriteBind(input, {"the configuration"},
	                 {{"generation", LogicalType::VARCHAR}, {"keys", LogicalType::UBIGINT}}, types, names);
}

unique_ptr<GlobalTableFunctionState> ConfigImportInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &data = input.bind_data->Cast<WriteData>();
	auto writer = GetWriter(context);
	JsonValue document;
	try {
		document = JsonValue::Parse(data.arguments[0]);
	} catch (std::exception &ex) {
		throw InvalidInputException("skein: the configuration is not JSON: %s", ErrorData(ex).RawMessage());
	}
	auto keys = document.IsObject() ? document.Find("keys") : nullptr;
	if (!keys || !keys->IsObject()) {
		throw InvalidInputException("skein: the configuration is to be {\"keys\": {<key>: <value>, ...}}, as "
		                            "skein_config_export() gives it");
	}
	vector<ConfigChange> changes;
	for (auto &entry : keys->Members()) {
		ConfigChange change;
		change.key = entry.first;
		if (entry.second.IsString()) {
			change.value = entry.second.AsString();
		} else {
			change.value = ConfigJsonText(entry.second);
		}
		if (StringUtil::StartsWith(change.key, "secrets/") && change.value.find("\"***\"") != string::npos) {
			throw InvalidInputException("skein: %s holds ***, which an export writes in place of a value that is no "
			                            "${env:} or ${file:} reference: put the reference there",
			                            change.key);
		}
		changes.push_back(std::move(change));
	}
	auto written = Write(writer, changes, data.expect, true);
	auto rows = make_uniq<RowsState>();
	rows->rows.push_back({Value(written.generation), Value::UBIGINT(changes.size())});
	return std::move(rows);
}

void ConfigExportFunction(DataChunk &, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto membership = EtcdMembership::Get(*context.db);
	auto applier = membership ? membership->Config() : nullptr;
	if (!applier) {
		throw InvalidInputException("skein: this process reads no configuration from etcd: set "
		                            "skein_etcd_config_prefix and skein_etcd_endpoints");
	}
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	ConstantVector::GetData<string_t>(result)[0] = StringVector::AddString(result, applier->Export());
}

struct OnClusterData : public TableFunctionData {
	string sql;
};

unique_ptr<FunctionData> OnClusterBind(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                       vector<Identifier> &names) {
	auto data = make_uniq<OnClusterData>();
	data->sql = Argument(input.inputs[0], "the statement");
	StringUtil::Trim(data->sql);
	while (!data->sql.empty() && (data->sql.back() == ';' || StringUtil::CharacterIsSpace(data->sql.back()))) {
		data->sql.pop_back();
	}
	for (auto &column : {"node", "address", "status", "error", "generation"}) {
		names.emplace_back(column);
		types.push_back(LogicalType::VARCHAR);
	}
	return std::move(data);
}

unique_ptr<GlobalTableFunctionState> OnClusterInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &data = input.bind_data->Cast<OnClusterData>();
	auto writer = GetWriter(context);
	auto translated = Translate(context, data.sql);
	if (translated.try_here) {
		TryHere(context, data.sql);
	}
	auto written = Write(writer, translated.changes, string(), false);
	auto outcomes = WaitForNodes(context, *writer.membership, written, translated.changes);
	string failed;
	auto rows = make_uniq<RowsState>();
	for (auto &outcome : outcomes) {
		if (outcome.status != "applied") {
			failed += (failed.empty() ? "" : "; ") + outcome.node + " (" + outcome.address + "): " + outcome.status +
			          (outcome.error.empty() ? string() : ": " + outcome.error);
		}
		rows->rows.push_back({Text(outcome.node), Value(outcome.address), Value(outcome.status), Text(outcome.error),
		                      Value(written.generation)});
	}
	if (!failed.empty()) {
		throw InvalidInputException("skein: ON CLUSTER: the change is written (generation %s of the configuration), "
		                            "and not every node applied it: %s",
		                            written.generation, failed);
	}
	return std::move(rows);
}

TableFunction OnClusterFunction() {
	return TableFunction("skein_on_cluster", {LogicalType::VARCHAR}, RowsFunction, OnClusterBind, OnClusterInit);
}

//===--------------------------------------------------------------------===//
// ON CLUSTER in a statement
//===--------------------------------------------------------------------===//
struct OnClusterParse : public ParserExtensionParseData {
	explicit OnClusterParse(string sql_p) : sql(std::move(sql_p)) {
	}
	string sql;

	unique_ptr<ParserExtensionParseData> Copy() const override {
		return make_uniq<OnClusterParse>(sql);
	}
	string ToString() const override {
		return sql;
	}
};

//! A statement DuckDB did not take: one that has ON CLUSTER at its top level is this extension's, as the statement
//! it is without the two words
ParserExtensionParseResult ParseOnCluster(ParserExtensionInfo *, const vector<SimpleToken> &tokens) {
	static const char *const STARTS[] = {"create", "drop", "attach", "detach", "load"};
	bool ours = false;
	if (!tokens.empty()) {
		auto first = StringUtil::Lower(tokens[0].text);
		for (auto start : STARTS) {
			ours = ours || first == start;
		}
	}
	if (!ours) {
		return ParserExtensionParseResult();
	}
	idx_t end = 0;
	idx_t depth = 0;
	optional_idx on;
	for (; end < tokens.size(); end++) {
		auto &text = tokens[end].text;
		if (text.empty() || text == ";") {
			break;
		}
		if (text == "(") {
			depth++;
		} else if (text == ")" && depth > 0) {
			depth--;
		} else if (depth == 0 && !on.IsValid() && end + 1 < tokens.size() && StringUtil::Lower(text) == "on" &&
		           StringUtil::Lower(tokens[end + 1].text) == "cluster") {
			on = end;
		}
	}
	if (!on.IsValid()) {
		return ParserExtensionParseResult();
	}
	string sql;
	for (idx_t i = 0; i < end; i++) {
		if (i == on.GetIndex() || i == on.GetIndex() + 1) {
			continue;
		}
		sql += (sql.empty() ? "" : " ") + tokens[i].text;
	}
	ParserExtensionParseResult result(make_uniq<OnClusterParse>(std::move(sql)));
	result.consumed_tokens = NumericCast<int64_t>(end);
	return result;
}

ParserExtensionPlanResult PlanOnCluster(ParserExtensionInfo *, ClientContext &,
                                        unique_ptr<ParserExtensionParseData> parse_data) {
	ParserExtensionPlanResult result;
	result.function = OnClusterFunction();
	result.parameters.push_back(Value(parse_data->Cast<OnClusterParse>().sql));
	result.requires_valid_transaction = true;
	result.return_type = StatementReturnType::QUERY_RESULT;
	return result;
}

} // namespace

void RegisterConfigWriting(ExtensionLoader &loader) {
	SecretType type;
	type.name = ETCD_SECRET_TYPE;
	type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	type.default_provider = "config";
	type.extension = "skein";
	loader.RegisterSecretType(type);
	CreateSecretFunction create {ETCD_SECRET_TYPE, "config", CreateEtcdSecret, {}};
	create.named_parameters["user"] = LogicalType::VARCHAR;
	create.named_parameters["password"] = LogicalType::VARCHAR;
	loader.RegisterFunction(create);

	TableFunction set("skein_config_set", {LogicalType::VARCHAR, LogicalType::VARCHAR}, RowsFunction, ConfigSetBind,
	                  ConfigSetInit);
	set.GetSignature().AddKeywordOnly("node", LogicalType::VARCHAR, Value(LogicalType::VARCHAR));
	set.GetSignature().AddKeywordOnly("expect", LogicalType::VARCHAR, Value(LogicalType::VARCHAR));
	loader.RegisterFunction(set);
	TableFunction reset("skein_config_reset", {LogicalType::VARCHAR}, RowsFunction, ConfigResetBind, ConfigResetInit);
	reset.GetSignature().AddKeywordOnly("node", LogicalType::VARCHAR, Value(LogicalType::VARCHAR));
	reset.GetSignature().AddKeywordOnly("expect", LogicalType::VARCHAR, Value(LogicalType::VARCHAR));
	loader.RegisterFunction(reset);
	TableFunction import("skein_config_import", {LogicalType::VARCHAR}, RowsFunction, ConfigImportBind,
	                     ConfigImportInit);
	import.GetSignature().AddKeywordOnly("expect", LogicalType::VARCHAR, Value(LogicalType::VARCHAR));
	loader.RegisterFunction(import);
	ScalarFunction export_function("skein_config_export", {}, LogicalType::VARCHAR, ConfigExportFunction);
	export_function.SetStability(FunctionStability::VOLATILE);
	export_function.SetFallible();
	loader.RegisterFunction(export_function);
	loader.RegisterFunction(OnClusterFunction());

	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.AddExtensionOption("skein_on_cluster_timeout_ms",
	                          "How long a statement with ON CLUSTER waits for the nodes to apply what it wrote, before "
	                          "it fails and says which of them did not",
	                          LogicalType::UBIGINT, Value::UBIGINT(DEFAULT_ON_CLUSTER_TIMEOUT_MS));
	ParserExtension extension;
	extension.parse_function = ParseOnCluster;
	extension.plan_function = PlanOnCluster;
	ParserExtension::Register(config, std::move(extension));
}

} // namespace skein
