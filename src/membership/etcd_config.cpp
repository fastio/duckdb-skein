// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/membership/etcd_config.hpp"

#include "skein/cascades/json.hpp"
#include "skein/membership/etcd.hpp"
#include "skein/settings.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/create_statement.hpp"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <set>
#include <sstream>

namespace skein {

using namespace duckdb;
using cascades::JsonQuote;
using cascades::JsonValue;

namespace {

constexpr const char *SETTINGS = "settings/";
constexpr const char *NODE = "node/";
constexpr const char *EXTENSIONS = "extensions/";
constexpr const char *SECRETS = "secrets/";
constexpr const char *CATALOGS = "catalogs/";
constexpr const char *OBJECTS = "objects/";

//! A failed key is tried again after 1, 2, 4 ... seconds, at most this often
constexpr int64_t LONGEST_RETRY_MICROS = 60LL * 1000 * 1000;

enum class KeyKind : uint8_t { SETTING, OWN_SETTING, OTHER_NODE, EXTENSION, SECRET, CATALOG, OBJECT, UNKNOWN };

struct ParsedKey {
	KeyKind kind = KeyKind::UNKNOWN;
	//! The setting, extension, secret, catalog, or <schema>.<object>
	string name;
};

ParsedKey ParseKey(const string &key, const string &node_id) {
	ParsedKey result;
	auto rest = [&](const char *prefix) {
		return StringUtil::StartsWith(key, prefix) ? key.substr(strlen(prefix)) : string();
	};
	if (!rest(SETTINGS).empty()) {
		result.kind = KeyKind::SETTING;
		result.name = rest(SETTINGS);
	} else if (!rest(NODE).empty()) {
		// node/<id>/settings/<name>
		auto tail = rest(NODE);
		auto slash = tail.find('/');
		if (slash == string::npos || slash == 0) {
			return result;
		}
		auto id = tail.substr(0, slash);
		auto after = tail.substr(slash + 1);
		if (!StringUtil::StartsWith(after, SETTINGS) || after.size() == strlen(SETTINGS)) {
			return result;
		}
		result.kind = !node_id.empty() && id == node_id ? KeyKind::OWN_SETTING : KeyKind::OTHER_NODE;
		result.name = after.substr(strlen(SETTINGS));
	} else if (!rest(EXTENSIONS).empty()) {
		result.kind = KeyKind::EXTENSION;
		result.name = rest(EXTENSIONS);
	} else if (!rest(SECRETS).empty()) {
		result.kind = KeyKind::SECRET;
		result.name = rest(SECRETS);
	} else if (!rest(CATALOGS).empty()) {
		result.kind = KeyKind::CATALOG;
		result.name = rest(CATALOGS);
	} else if (!rest(OBJECTS).empty()) {
		result.kind = KeyKind::OBJECT;
		result.name = rest(OBJECTS);
	}
	if (result.name.find('/') != string::npos) {
		result.kind = KeyKind::UNKNOWN;
	}
	return result;
}

//! A name of a setting, an extension, a secret or a catalog: plain, so that it goes into SQL as it is
void CheckName(const string &name) {
	if (name.empty()) {
		throw InvalidInputException("an empty name");
	}
	for (auto c : name) {
		if (!(StringUtil::CharacterIsAlphaNumeric(c) || c == '_')) {
			throw InvalidInputException("\"%s\" is no name: only letters, digits and _", name);
		}
	}
}

string Identifier(const string &name) {
	return KeywordHelper::WriteOptionallyQuoted(name);
}

string Literal(const string &text) {
	return KeywordHelper::WriteQuotedAndEscaped(text, '\'');
}

JsonValue ParseValue(const string &value) {
	try {
		auto parsed = JsonValue::Parse(value);
		if (parsed.IsObject()) {
			return parsed;
		}
	} catch (std::exception &) {
	}
	throw InvalidInputException("its value is not a JSON object");
}

string StringMember(const JsonValue &object, const char *member, bool required) {
	auto found = object.Find(member);
	if (!found || found->IsNull()) {
		if (required) {
			throw InvalidInputException("its value has no \"%s\"", member);
		}
		return string();
	}
	if (!found->IsString()) {
		throw InvalidInputException("\"%s\" is not a string", member);
	}
	return found->AsString();
}

//! A JSON number as SQL: an integer as one, anything else with its fraction
string NumberText(const JsonValue &value) {
	auto number = value.AsDouble();
	if (number == static_cast<double>(value.AsInt64())) {
		return std::to_string(value.AsInt64());
	}
	return std::to_string(number);
}

//! A setting's value as text: a string as it is, a number or a boolean as JSON writes it
string SettingText(const JsonValue &object) {
	auto found = object.Find("value");
	if (!found) {
		throw InvalidInputException("its value has no \"value\"");
	}
	if (found->IsString()) {
		return found->AsString();
	}
	if (found->IsNumber()) {
		return NumberText(*found);
	}
	if (!found->IsNull() && !found->IsArray() && !found->IsObject()) {
		return found->AsBool() ? "true" : "false";
	}
	throw InvalidInputException("\"value\" is to be a string, a number or a boolean");
}

//! The options of a secret or a catalog as SQL: (k v, ...). The names of the options that were written out
//! literally go to `literal`.
string Options(const JsonValue &object, vector<string> &literal, bool leading_comma) {
	auto found = object.Find("options");
	if (!found || found->IsNull()) {
		return string();
	}
	if (!found->IsObject()) {
		throw InvalidInputException("\"options\" is not an object");
	}
	string sql;
	for (auto &member : found->Members()) {
		CheckName(member.first);
		auto &value = member.second;
		string text;
		if (value.IsString()) {
			string resolved;
			if (ResolveReference(value.AsString(), resolved)) {
				text = Literal(resolved);
			} else {
				text = Literal(value.AsString());
				literal.push_back(StringUtil::Lower(member.first));
			}
		} else if (value.IsNumber()) {
			text = NumberText(value);
			literal.push_back(StringUtil::Lower(member.first));
		} else if (value.IsArray()) {
			text = "[";
			for (auto &element : value.AsArray()) {
				if (!element.IsString()) {
					throw InvalidInputException("option \"%s\": a list holds only strings", member.first);
				}
				string resolved;
				text += (text.size() > 1 ? ", " : "") +
				        Literal(ResolveReference(element.AsString(), resolved) ? resolved : element.AsString());
			}
			text += "]";
		} else if (!value.IsNull() && !value.IsObject()) {
			text = value.AsBool() ? "true" : "false";
		} else {
			throw InvalidInputException("option \"%s\" is to be a string, a number, a boolean or a list", member.first);
		}
		sql += (sql.empty() && !leading_comma ? "" : ", ") + Identifier(member.first) + " " + text;
	}
	return sql;
}

bool QueryOk(Connection &con, const string &sql, string &error) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		error = result->GetError();
		return false;
	}
	return true;
}

void Run(Connection &con, const string &sql) {
	string error;
	if (!QueryOk(con, sql, error)) {
		throw InvalidInputException(error);
	}
}

//! The rows of `sql`, as text (NULL as empty)
vector<vector<string>> Rows(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		throw InvalidInputException(result->GetError());
	}
	vector<vector<string>> rows;
	while (auto chunk = result->Fetch()) {
		if (chunk->size() == 0) {
			break;
		}
		for (idx_t row = 0; row < chunk->size(); row++) {
			vector<string> values;
			for (idx_t column = 0; column < chunk->ColumnCount(); column++) {
				auto value = chunk->GetValue(column, row);
				values.push_back(value.IsNull() ? string() : value.ToString());
			}
			rows.push_back(std::move(values));
		}
	}
	return rows;
}

string SingleValue(Connection &con, const string &sql) {
	auto rows = Rows(con, sql);
	return rows.empty() || rows[0].empty() ? string() : rows[0][0];
}

//! What a key of objects/ creates
struct ObjectDefinition {
	unique_ptr<SQLStatement> statement;
	//! VIEW, MACRO, MACRO TABLE
	string kind;
	//! <schema>.<name>, lower case
	string qualified;
	//! <schema>.<name> as SQL
	string qualified_sql;
};

//! `name`: what the key says it creates; null when there is no key yet
ObjectDefinition ParseObject(ClientContext &context, const string *name, const string &sql) {
	Parser parser(context);
	parser.ParseQuery(sql);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::CREATE_STATEMENT) {
		throw InvalidInputException("\"sql\" is to be one CREATE VIEW or CREATE MACRO");
	}
	ObjectDefinition result;
	auto &create = parser.statements[0]->Cast<CreateStatement>();
	auto &info = *create.info;
	switch (info.type) {
	case CatalogType::VIEW_ENTRY:
		result.kind = "VIEW";
		break;
	case CatalogType::MACRO_ENTRY:
		result.kind = "MACRO";
		break;
	case CatalogType::TABLE_MACRO_ENTRY:
		result.kind = "MACRO TABLE";
		break;
	default:
		throw InvalidInputException("\"sql\" is to be one CREATE VIEW or CREATE MACRO");
	}
	if (info.temporary) {
		throw InvalidInputException("a temporary object is of one session, not of the cluster");
	}
	auto &qualified = info.GetQualifiedName();
	const auto &object = qualified.Name().GetIdentifierName();
	const auto &catalog = qualified.Catalog().GetIdentifierName();
	if (!catalog.empty() && catalog != INVALID_CATALOG) {
		throw InvalidInputException("\"sql\" names a database (%s): objects of the configuration are in the default "
		                            "one",
		                            catalog);
	}
	auto given_schema = qualified.Schema().GetIdentifierName();
	const bool schema_given = !given_schema.empty() && given_schema != INVALID_SCHEMA;
	auto schema = schema_given ? given_schema : string(DEFAULT_SCHEMA);
	result.qualified = StringUtil::Lower(schema + "." + object);
	result.qualified_sql = Identifier(schema) + "." + Identifier(object);
	if (name && result.qualified != StringUtil::Lower(*name) &&
	    !(!schema_given && StringUtil::Lower(object) == StringUtil::Lower(*name))) {
		throw InvalidInputException("\"sql\" creates %s, and the key is objects/%s: they are to be the same",
		                            result.qualified, *name);
	}
	info.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	result.statement = std::move(parser.statements[0]);
	return result;
}

string StateName(ConfigItemState state) {
	switch (state) {
	case ConfigItemState::APPLIED:
		return "applied";
	case ConfigItemState::FAILED:
		return "failed";
	case ConfigItemState::PENDING_RESTART:
		return "pending_restart";
	case ConfigItemState::DRIFT:
		return "drift";
	case ConfigItemState::OVERRIDDEN:
		return "overridden";
	}
	return "applied";
}

} // namespace

bool IsBootstrapSetting(const string &name_p) {
	auto name = StringUtil::Lower(name_p);
	static const char *const BOOTSTRAP[] = {"skein_port",           "skein_listen_address", "skein_node_id",
	                                        "skein_cluster_secret", "skein_tls_cert_file",  "skein_tls_key_file",
	                                        "skein_tls_ca_file"};
	for (auto bootstrap : BOOTSTRAP) {
		if (name == bootstrap) {
			return true;
		}
	}
	return StringUtil::StartsWith(name, "skein_etcd_") || StringUtil::StartsWith(name, "skein_config_");
}

string ConfigObjectKey(ClientContext &context, const string &sql) {
	return OBJECTS + ParseObject(context, nullptr, sql).qualified;
}

void CheckConfigName(const string &name) {
	CheckName(name);
}

bool ResolveReference(const string &value, string &resolved) {
	if (!StringUtil::StartsWith(value, "${") || !StringUtil::EndsWith(value, "}")) {
		return false;
	}
	auto inner = value.substr(2, value.size() - 3);
	if (StringUtil::StartsWith(inner, "env:")) {
		auto name = inner.substr(4);
		auto found = name.empty() ? nullptr : std::getenv(name.c_str());
		if (!found) {
			throw InvalidInputException("%s: this node has no environment variable %s", value, name);
		}
		resolved = found;
		return true;
	}
	if (StringUtil::StartsWith(inner, "file:")) {
		auto path = inner.substr(5);
		std::ifstream file(path, std::ios::binary);
		if (path.empty() || !file) {
			throw InvalidInputException("%s: this node cannot read %s", value, path);
		}
		std::stringstream content;
		content << file.rdbuf();
		resolved = content.str();
		// (a file written by hand ends with a newline, which is no part of the secret)
		while (!resolved.empty() && (resolved.back() == '\n' || resolved.back() == '\r')) {
			resolved.pop_back();
		}
		return true;
	}
	return false;
}

struct ConfigApplier::State {
	weak_ptr<DatabaseInstance> database;

	//! What the node did for a key; only the applying thread touches these
	struct Applied {
		string value;
		//! objects/: the kind and the qualified name it created; settings: the name
		string kind;
		string qualified;
		//! settings: the value read back once it was set
		string read_back;
		//! secrets: the options DuckDB redacts
		vector<string> redacted;
	};
	//! By key; settings by settings/<name>, whichever key gave the value
	std::map<string, Applied> applied;
	struct Retry {
		idx_t attempts = 0;
		timestamp_t next;
		string value;
	};
	std::map<string, Retry> retries;

	mutable std::mutex lock;
	string node_id;
	ConfigSnapshot desired;
	ConfigStatus status;
	std::map<string, ConfigItemStatus> items;
	//! By key of a secret that was created: the options DuckDB redacts, for the export
	std::map<string, vector<string>> redacted;

	void Record(const string &key, ConfigItemState item_state, const string &error, const string &generation,
	            bool done) {
		std::lock_guard<std::mutex> guard(lock);
		auto &item = items[key];
		item.key = key;
		item.state = item_state;
		item.error = error;
		item.generation = generation;
		if (done) {
			item.applied = true;
			item.applied_at = Timestamp::GetCurrentTimestamp();
		}
	}

	//! Whether a key that failed with `value` is to be tried now
	bool RetryDue(const string &key, const string &value) {
		auto found = retries.find(key);
		if (found == retries.end() || found->second.value != value) {
			return true;
		}
		return Timestamp::GetCurrentTimestamp() >= found->second.next;
	}

	void Failed(const string &key, const string &value) {
		auto &retry = retries[key];
		if (retry.value != value) {
			retry = Retry();
			retry.value = value;
		}
		auto delay = MinValue<int64_t>(LONGEST_RETRY_MICROS, 1000000LL << MinValue<idx_t>(retry.attempts, 6));
		retry.attempts++;
		retry.next =
		    Timestamp::FromEpochMicroSeconds(Timestamp::GetEpochMicroSeconds(Timestamp::GetCurrentTimestamp()) + delay);
	}

	void Succeeded(const string &key) {
		retries.erase(key);
	}
};

ConfigApplier::ConfigApplier(weak_ptr<DatabaseInstance> db, string node_id) : state(make_uniq<State>()) {
	state->database = std::move(db);
	state->node_id = std::move(node_id);
}

ConfigApplier::~ConfigApplier() {
}

void ConfigApplier::SetNodeId(const string &node_id) {
	std::lock_guard<std::mutex> guard(state->lock);
	state->node_id = node_id;
}

void ConfigApplier::Polled(const string &error) {
	std::lock_guard<std::mutex> guard(state->lock);
	state->status.polled = true;
	state->status.last_poll = Timestamp::GetCurrentTimestamp();
	state->status.error = error;
}

void ConfigApplier::Apply(const ConfigSnapshot &snapshot, const string &source) {
	auto db = state->database.lock();
	if (!db) {
		return;
	}
	string node_id;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		node_id = state->node_id;
	}
	const auto &generation = snapshot.generation;
	bool changed = false;
	{
		Connection con(*db);
		const bool inline_secrets = BoolSetting(*db, "skein_config_inline_secrets", DEFAULT_CONFIG_INLINE_SECRETS);
		const bool correct_drift =
		    StringUtil::Lower(StringSetting(*db, "skein_config_drift", DEFAULT_CONFIG_DRIFT)) == "correct";

		// What the snapshot asks for, by kind. A setting is asked for by its node's key when there is one.
		std::map<string, std::pair<string, string>> settings; // name -> (key, value)
		std::map<string, string> extensions, secrets, catalogs, objects;
		vector<string> overridden;
		std::set<string> seen;
		for (auto &entry : snapshot.keys) {
			auto parsed = ParseKey(entry.first, node_id);
			switch (parsed.kind) {
			case KeyKind::SETTING: {
				auto name = StringUtil::Lower(parsed.name);
				if (settings.count(name) && settings[name].first != entry.first) {
					overridden.push_back(entry.first);
					break;
				}
				settings[name] = {entry.first, entry.second};
				break;
			}
			case KeyKind::OWN_SETTING: {
				auto name = StringUtil::Lower(parsed.name);
				auto existing = settings.find(name);
				if (existing != settings.end()) {
					overridden.push_back(existing->second.first);
				}
				settings[name] = {entry.first, entry.second};
				break;
			}
			case KeyKind::OTHER_NODE:
				continue;
			case KeyKind::EXTENSION:
				extensions[entry.first] = entry.second;
				break;
			case KeyKind::SECRET:
				secrets[entry.first] = entry.second;
				break;
			case KeyKind::CATALOG:
				catalogs[entry.first] = entry.second;
				break;
			case KeyKind::OBJECT:
				objects[entry.first] = entry.second;
				break;
			case KeyKind::UNKNOWN:
				state->Record(entry.first, ConfigItemState::FAILED,
				              "not a key of the configuration (settings/, node/<id>/settings/, extensions/, "
				              "secrets/, catalogs/, objects/)",
				              generation, false);
				break;
			}
			seen.insert(entry.first);
		}
		for (auto &key : overridden) {
			state->Record(key, ConfigItemState::OVERRIDDEN, "this node's own key sets it", generation, false);
		}

		// Undo what is no longer asked for: objects before the catalogs they may read, settings last
		auto asked = [&](const string &key) {
			for (auto &setting : settings) {
				if (setting.second.first == key) {
					return true;
				}
			}
			return extensions.count(key) || secrets.count(key) || catalogs.count(key) || objects.count(key);
		};
		const char *const undo_order[] = {OBJECTS, CATALOGS, SECRETS, SETTINGS, EXTENSIONS};
		for (auto prefix : undo_order) {
			for (auto it = state->applied.begin(); it != state->applied.end();) {
				const auto key = it->first;
				auto &done = it->second;
				const bool setting_key = StringUtil::StartsWith(key, "settings/");
				if (!StringUtil::StartsWith(key, prefix) ||
				    (setting_key ? settings.count(done.kind) > 0 : asked(key))) {
					++it;
					continue;
				}
				string sql;
				if (prefix == OBJECTS) {
					sql = "DROP " + done.kind + " IF EXISTS " + done.qualified;
				} else if (prefix == CATALOGS) {
					sql = "DETACH DATABASE IF EXISTS " + Identifier(done.kind);
				} else if (prefix == SECRETS) {
					sql = "DROP SECRET IF EXISTS " + Identifier(done.kind);
				} else if (prefix == SETTINGS) {
					sql = "RESET GLOBAL " + Identifier(done.kind);
				}
				if (prefix == EXTENSIONS) {
					// a loaded extension stays loaded
					state->Record(key, ConfigItemState::PENDING_RESTART,
					              "no longer asked for; an extension cannot be unloaded: restart the node", generation,
					              false);
					it = state->applied.erase(it);
					continue;
				}
				string error;
				if (!QueryOk(con, sql, error)) {
					state->Record(key, ConfigItemState::FAILED, "could not undo it: " + error, generation, false);
					++it;
					continue;
				}
				changed = true;
				{
					std::lock_guard<std::mutex> guard(state->lock);
					state->items.erase(key);
				}
				state->retries.erase(key);
				it = state->applied.erase(it);
			}
		}

		// Apply what is new or changed: extensions, settings, secrets, catalogs, then objects (which may read
		// the catalogs and each other)
		auto attempt = [&](const string &key, const string &value, const std::function<void(State::Applied &)> &apply) {
			auto found = state->applied.find(key);
			if (found != state->applied.end() && found->second.value == value) {
				return;
			}
			if (!state->RetryDue(key, value)) {
				return;
			}
			try {
				State::Applied done = found != state->applied.end() ? found->second : State::Applied();
				apply(done);
				done.value = value;
				state->applied[key] = std::move(done);
				state->Succeeded(key);
				state->Record(key, ConfigItemState::APPLIED, string(), generation, true);
				changed = true;
			} catch (std::exception &ex) {
				state->Failed(key, value);
				state->Record(key, ConfigItemState::FAILED, ErrorData(ex).RawMessage(), generation, false);
			}
		};

		for (auto &entry : extensions) {
			attempt(entry.first, entry.second, [&](State::Applied &done) {
				auto name = entry.first.substr(strlen(EXTENSIONS));
				CheckName(name);
				Run(con, "LOAD " + Identifier(name));
				done.kind = name;
			});
		}

		for (auto &entry : settings) {
			const auto &name = entry.first;
			const auto &key = entry.second.first;
			const auto &value = entry.second.second;
			// (kept under settings/<name>, whichever key gave it, so that a node override replacing the global key
			// is a change of value, not an undo)
			const auto applied_key = string(SETTINGS) + name;
			auto found = state->applied.find(applied_key);
			const auto tagged = key + "\n" + value;
			if (found != state->applied.end() && found->second.value == tagged) {
				continue;
			}
			if (!state->RetryDue(key, value)) {
				continue;
			}
			try {
				CheckName(name);
				if (IsBootstrapSetting(name)) {
					throw InvalidInputException("%s is set where the node starts, never from etcd", name);
				}
				auto text = SettingText(ParseValue(value));
				Run(con, "SET GLOBAL " + Identifier(name) + " = " + Literal(text));
				State::Applied done;
				done.kind = name;
				done.value = tagged;
				done.read_back = SingleValue(con, "SELECT value FROM duckdb_settings() WHERE name = " + Literal(name));
				state->applied[applied_key] = std::move(done);
				state->Succeeded(key);
				state->Record(key, ConfigItemState::APPLIED, string(), generation, true);
				changed = true;
			} catch (std::exception &ex) {
				state->Failed(key, value);
				state->Record(key, ConfigItemState::FAILED, ErrorData(ex).RawMessage(), generation, false);
			}
		}

		// settings changed on the node since they were set
		{
			vector<string> names;
			for (auto &entry : state->applied) {
				if (StringUtil::StartsWith(entry.first, SETTINGS)) {
					names.push_back(Literal(entry.second.kind));
				}
			}
			if (!names.empty()) {
				vector<vector<string>> rows;
				try {
					rows = Rows(con, "SELECT name, value FROM duckdb_settings() WHERE name IN (" +
					                     StringUtil::Join(names, ", ") + ")");
				} catch (std::exception &) {
					// looked at again at the next poll
				}
				{
					for (auto &row : rows) {
						auto &name = row[0];
						auto &done = state->applied[string(SETTINGS) + StringUtil::Lower(name)];
						auto key = done.value.substr(0, done.value.find('\n'));
						const auto &current = row[1];
						if (current == done.read_back) {
							bool was_drift = false;
							{
								std::lock_guard<std::mutex> guard(state->lock);
								auto item = state->items.find(key);
								was_drift = item != state->items.end() && item->second.state == ConfigItemState::DRIFT;
							}
							if (was_drift) {
								state->Record(key, ConfigItemState::APPLIED, string(), generation, false);
							}
							continue;
						}
						if (correct_drift) {
							string error;
							auto text = SettingText(ParseValue(done.value.substr(done.value.find('\n') + 1)));
							if (QueryOk(con, "SET GLOBAL " + Identifier(name) + " = " + Literal(text), error)) {
								state->Record(key, ConfigItemState::APPLIED, string(), generation, true);
								changed = true;
								continue;
							}
						}
						state->Record(key, ConfigItemState::DRIFT,
						              "set to " + current + " on this node; the configuration says " + done.read_back,
						              generation, false);
					}
				}
			}
		}

		for (auto &entry : secrets) {
			attempt(entry.first, entry.second, [&](State::Applied &done) {
				auto name = entry.first.substr(strlen(SECRETS));
				CheckName(name);
				auto object = ParseValue(entry.second);
				auto type = StringMember(object, "type", true);
				CheckName(type);
				vector<string> literal;
				auto options = Options(object, literal, true);
				Run(con, "CREATE OR REPLACE SECRET " + Identifier(name) + " (TYPE " + Identifier(type) + options + ")");
				// which of its options DuckDB holds to be secret: those cannot come from etcd as they are
				done.redacted.clear();
				con.BeginTransaction();
				try {
					auto &context = *con.context;
					auto secret = SecretManager::Get(context).GetSecretByName(
					    CatalogTransaction::GetSystemCatalogTransaction(context), name);
					if (secret && secret->secret) {
						auto key_value = dynamic_cast<const KeyValueSecret *>(secret->secret.get());
						if (key_value) {
							for (auto &redacted : key_value->redact_keys) {
								done.redacted.push_back(StringUtil::Lower(redacted.GetIdentifierName()));
							}
						}
					}
				} catch (...) {
					con.Rollback();
					throw;
				}
				con.Commit();
				if (!inline_secrets) {
					for (auto &option : literal) {
						if (std::find(done.redacted.begin(), done.redacted.end(), option) != done.redacted.end()) {
							Run(con, "DROP SECRET IF EXISTS " + Identifier(name));
							throw InvalidInputException(
							    "the value of %s is to be ${env:NAME} or ${file:/path}: etcd holds no credentials "
							    "(unless skein_config_inline_secrets is set on the node)",
							    option);
						}
					}
				}
				done.kind = name;
				std::lock_guard<std::mutex> guard(state->lock);
				state->redacted[entry.first] = done.redacted;
			});
		}

		for (auto &entry : catalogs) {
			attempt(entry.first, entry.second, [&](State::Applied &done) {
				auto name = entry.first.substr(strlen(CATALOGS));
				CheckName(name);
				auto object = ParseValue(entry.second);
				auto path = StringMember(object, "path", true);
				string resolved;
				if (ResolveReference(path, resolved)) {
					path = resolved;
				}
				vector<string> literal;
				auto options = Options(object, literal, false);
				if (!done.kind.empty()) {
					// a change: attached again with what it is now
					Run(con, "DETACH DATABASE IF EXISTS " + Identifier(name));
					done.kind.clear();
				} else if (SingleValue(con, "SELECT count(*) FROM duckdb_databases() WHERE database_name = " +
				                                Literal(name)) != "0") {
					throw InvalidInputException("a database named %s is attached on this node already, not by the "
					                            "configuration",
					                            name);
				}
				Run(con, "ATTACH " + Literal(path) + " AS " + Identifier(name) +
				             (options.empty() ? string() : " (" + options + ")"));
				done.kind = name;
			});
		}

		// objects in rounds: one that reads another is created once that one is
		vector<std::pair<string, string>> pending;
		for (auto &entry : objects) {
			auto found = state->applied.find(entry.first);
			if ((found == state->applied.end() || found->second.value != entry.second) &&
			    state->RetryDue(entry.first, entry.second)) {
				pending.emplace_back(entry.first, entry.second);
			}
		}
		std::map<string, string> last_error;
		for (bool progress = true; progress && !pending.empty();) {
			progress = false;
			for (auto it = pending.begin(); it != pending.end();) {
				const auto &key = it->first;
				const auto &value = it->second;
				try {
					auto name = key.substr(strlen(OBJECTS));
					auto sql = StringMember(ParseValue(value), "sql", true);
					auto definition = ParseObject(*con.context, &name, sql);
					auto found = state->applied.find(key);
					if (found != state->applied.end() && found->second.kind != definition.kind) {
						Run(con, "DROP " + found->second.kind + " IF EXISTS " + found->second.qualified);
					}
					auto result = con.Query(std::move(definition.statement));
					if (result->HasError()) {
						throw InvalidInputException(result->GetError());
					}
					State::Applied done;
					done.value = value;
					done.kind = definition.kind;
					done.qualified = definition.qualified_sql;
					state->applied[key] = std::move(done);
					state->Succeeded(key);
					state->Record(key, ConfigItemState::APPLIED, string(), generation, true);
					changed = true;
					progress = true;
					it = pending.erase(it);
				} catch (std::exception &ex) {
					last_error[key] = ErrorData(ex).RawMessage();
					++it;
				}
			}
		}
		for (auto &entry : pending) {
			state->Failed(entry.first, entry.second);
			state->Record(entry.first, ConfigItemState::FAILED, last_error[entry.first], generation, false);
		}

		// the status of keys that went away with nothing to undo
		std::lock_guard<std::mutex> guard(state->lock);
		for (auto it = state->items.begin(); it != state->items.end();) {
			const bool keep = seen.count(it->first) || it->second.state == ConfigItemState::PENDING_RESTART ||
			                  (it->second.state == ConfigItemState::FAILED && state->applied.count(it->first));
			it = keep ? std::next(it) : state->items.erase(it);
		}
	}
	std::lock_guard<std::mutex> guard(state->lock);
	state->desired = snapshot;
	state->status.source = source;
	state->status.generation = generation;
	state->status.revision = snapshot.generation_revision;
	if (changed) {
		state->status.changed = true;
		state->status.last_change = Timestamp::GetCurrentTimestamp();
	}
	state->status.items = state->items.size();
	state->status.failed = state->status.pending_restart = state->status.drift = 0;
	for (auto &item : state->items) {
		switch (item.second.state) {
		case ConfigItemState::FAILED:
			state->status.failed++;
			break;
		case ConfigItemState::PENDING_RESTART:
			state->status.pending_restart++;
			break;
		case ConfigItemState::DRIFT:
			state->status.drift++;
			break;
		default:
			break;
		}
	}
}

ConfigStatus ConfigApplier::Status() const {
	std::lock_guard<std::mutex> guard(state->lock);
	return state->status;
}

vector<ConfigItemStatus> ConfigApplier::Items() const {
	std::lock_guard<std::mutex> guard(state->lock);
	vector<ConfigItemStatus> result;
	for (auto &item : state->items) {
		result.push_back(item.second);
	}
	return result;
}

ConfigSnapshot ConfigApplier::Desired() const {
	std::lock_guard<std::mutex> guard(state->lock);
	return state->desired;
}

//===--------------------------------------------------------------------===//
// skein_config(), skein_config_status(), skein_config_items()
//===--------------------------------------------------------------------===//
namespace {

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

unique_ptr<FunctionData> Bind(const child_list_t<LogicalType> &columns, vector<LogicalType> &types,
                              vector<duckdb::Identifier> &names) {
	for (auto &column : columns) {
		names.emplace_back(column.first);
		types.push_back(column.second);
	}
	return make_uniq<TableFunctionData>();
}

Value Text(const string &text) {
	return text.empty() ? Value(LogicalType::VARCHAR) : Value(text);
}

Value Time(bool known, timestamp_t time) {
	return known ? Value::TIMESTAMPTZ(timestamp_tz_t(time)) : Value(LogicalType::TIMESTAMP_TZ);
}

//! A JSON value as text again
void WriteJson(cascades::JsonWriter &writer, const JsonValue &value) {
	if (value.IsNull()) {
		writer.Null();
	} else if (value.IsString()) {
		writer.String(value.AsString());
	} else if (value.IsNumber()) {
		auto number = value.AsDouble();
		if (number == static_cast<double>(value.AsInt64())) {
			writer.SignedInteger(value.AsInt64());
		} else {
			writer.Number(number);
		}
	} else if (value.IsArray()) {
		writer.BeginArray();
		for (auto &element : value.AsArray()) {
			WriteJson(writer, element);
		}
		writer.EndArray();
	} else if (value.IsObject()) {
		writer.BeginObject();
		for (auto &member : value.Members()) {
			writer.Key(member.first);
			WriteJson(writer, member.second);
		}
		writer.EndObject();
	} else {
		writer.Boolean(value.AsBool());
	}
}

} // namespace

string ConfigJsonText(const JsonValue &value) {
	cascades::JsonWriter writer;
	WriteJson(writer, value);
	return writer.Text();
}

namespace {

//! A secret's value with what is not a reference to the node's environment hidden, unless it is the type
//! With `redacted`, only those of its options are hidden.
string Masked(const string &value, const vector<string> *redacted = nullptr) {
	try {
		auto parsed = JsonValue::Parse(value);
		if (!parsed.IsObject()) {
			return "***";
		}
		cascades::JsonWriter writer;
		writer.BeginObject();
		for (auto &member : parsed.Members()) {
			writer.Key(member.first);
			if (member.first != "options" || !member.second.IsObject()) {
				if (member.second.IsString()) {
					writer.String(member.second.AsString());
				} else {
					writer.String("***");
				}
				continue;
			}
			writer.BeginObject();
			for (auto &option : member.second.Members()) {
				writer.Key(option.first);
				bool reference = false;
				if (option.second.IsString()) {
					auto &text = option.second.AsString();
					reference = StringUtil::StartsWith(text, "${env:") || StringUtil::StartsWith(text, "${file:");
				}
				const bool shown =
				    reference || (redacted && std::find(redacted->begin(), redacted->end(),
				                                        StringUtil::Lower(option.first)) == redacted->end());
				if (!shown) {
					writer.String("***");
				} else if (option.second.IsString()) {
					writer.String(option.second.AsString());
				} else {
					writer.Raw(ConfigJsonText(option.second));
				}
			}
			writer.EndObject();
		}
		writer.EndObject();
		return writer.Text();
	} catch (std::exception &) {
		return "***";
	}
}

shared_ptr<ConfigApplier> ApplierOf(ClientContext &context) {
	auto membership = EtcdMembership::Get(*context.db);
	return membership ? membership->Config() : nullptr;
}

unique_ptr<FunctionData> ConfigBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                    vector<duckdb::Identifier> &names) {
	return Bind({{"key", LogicalType::VARCHAR}, {"value", LogicalType::VARCHAR}}, types, names);
}

unique_ptr<GlobalTableFunctionState> ConfigInit(ClientContext &context, TableFunctionInitInput &) {
	auto rows = make_uniq<RowsState>();
	if (auto applier = ApplierOf(context)) {
		auto desired = applier->Desired();
		for (auto &entry : desired.keys) {
			auto value = StringUtil::StartsWith(entry.first, SECRETS) ? Masked(entry.second) : entry.second;
			rows->rows.push_back({Value(entry.first), Value(value)});
		}
	}
	return std::move(rows);
}

unique_ptr<FunctionData> ConfigStatusBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                          vector<duckdb::Identifier> &names) {
	return Bind({{"prefix", LogicalType::VARCHAR},
	             {"source", LogicalType::VARCHAR},
	             {"generation", LogicalType::VARCHAR},
	             {"last_poll", LogicalType::TIMESTAMP_TZ},
	             {"last_change", LogicalType::TIMESTAMP_TZ},
	             {"items", LogicalType::UBIGINT},
	             {"failed", LogicalType::UBIGINT},
	             {"pending_restart", LogicalType::UBIGINT},
	             {"drift", LogicalType::UBIGINT},
	             {"error", LogicalType::VARCHAR}},
	            types, names);
}

unique_ptr<GlobalTableFunctionState> ConfigStatusInit(ClientContext &context, TableFunctionInitInput &) {
	auto rows = make_uniq<RowsState>();
	auto membership = EtcdMembership::Get(*context.db);
	auto applier = membership ? membership->Config() : nullptr;
	if (applier) {
		auto status = applier->Status();
		rows->rows.push_back({Value(membership->ConfigPrefix()), Text(status.source), Text(status.generation),
		                      Time(status.polled, status.last_poll), Time(status.changed, status.last_change),
		                      Value::UBIGINT(status.items), Value::UBIGINT(status.failed),
		                      Value::UBIGINT(status.pending_restart), Value::UBIGINT(status.drift),
		                      Text(status.error)});
	}
	return std::move(rows);
}

unique_ptr<FunctionData> ConfigItemsBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                         vector<duckdb::Identifier> &names) {
	return Bind({{"key", LogicalType::VARCHAR},
	             {"state", LogicalType::VARCHAR},
	             {"generation", LogicalType::VARCHAR},
	             {"applied_at", LogicalType::TIMESTAMP_TZ},
	             {"error", LogicalType::VARCHAR}},
	            types, names);
}

unique_ptr<GlobalTableFunctionState> ConfigItemsInit(ClientContext &context, TableFunctionInitInput &) {
	auto rows = make_uniq<RowsState>();
	if (auto applier = ApplierOf(context)) {
		for (auto &item : applier->Items()) {
			rows->rows.push_back({Value(item.key), Value(StateName(item.state)), Text(item.generation),
			                      Time(item.applied, item.applied_at), Text(item.error)});
		}
	}
	return std::move(rows);
}

} // namespace

string ConfigApplier::Export() const {
	std::lock_guard<std::mutex> guard(state->lock);
	const auto &snapshot = state->desired;
	cascades::JsonWriter writer;
	writer.BeginObject();
	writer.Key("generation");
	writer.String(snapshot.generation);
	writer.Key("keys");
	writer.BeginObject();
	for (auto &entry : snapshot.keys) {
		writer.Key(entry.first);
		auto value = entry.second;
		if (StringUtil::StartsWith(entry.first, SECRETS)) {
			auto known = state->redacted.find(entry.first);
			value = Masked(value, known == state->redacted.end() ? nullptr : &known->second);
		}
		// (as JSON where it is JSON, which every key the nodes apply is)
		bool json = false;
		try {
			json = JsonValue::Parse(value).IsObject();
		} catch (std::exception &) {
		}
		if (json) {
			writer.Raw(value);
		} else {
			writer.String(value);
		}
	}
	writer.EndObject();
	writer.EndObject();
	return writer.Text();
}

TableFunction GetConfigFunction() {
	return TableFunction("skein_config", {}, RowsFunction, ConfigBind, ConfigInit);
}

TableFunction GetConfigStatusFunction() {
	return TableFunction("skein_config_status", {}, RowsFunction, ConfigStatusBind, ConfigStatusInit);
}

TableFunction GetConfigItemsFunction() {
	return TableFunction("skein_config_items", {}, RowsFunction, ConfigItemsBind, ConfigItemsInit);
}

} // namespace skein
