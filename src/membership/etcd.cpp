// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/membership/etcd.hpp"

#include "skein/membership/etcd_config.hpp"

#include "skein/cascades/json.hpp"
#include "skein/contracts/contracts.hpp"
#include "skein/membership/nodes.hpp"
#include "skein/rpc/protocol.hpp"
#include "skein/rpc/rpc_channels.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/planner/extension_callback.hpp"
#include "duckdb/main/database.hpp"

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/errno.pb.h>
#include <brpc/progressive_reader.h>

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <fstream>
#include <functional>
#include <mutex>
#include <set>
#include <sstream>
#include <thread>

namespace skein {

using namespace duckdb;
using cascades::JsonQuote;
using cascades::JsonValue;

vector<string> ParseEtcdEndpoints(const string &list) {
	vector<string> result;
	for (auto &part : StringUtil::Split(list, ',')) {
		auto entry = part;
		StringUtil::Trim(entry);
		if (entry.empty()) {
			continue;
		}
		string scheme = "http://";
		auto address = entry;
		for (auto known : {"http://", "https://"}) {
			if (StringUtil::StartsWith(StringUtil::Lower(entry), known)) {
				scheme = known;
				address = entry.substr(strlen(known));
			}
		}
		while (StringUtil::EndsWith(address, "/")) {
			address.pop_back();
		}
		try {
			// (the same host:port a node is listed with)
			if (ParseNodeList(address).size() != 1) {
				throw InvalidInputException("not one address");
			}
		} catch (InvalidInputException &) {
			throw InvalidInputException("skein_etcd_endpoints: '%s' is not [http://|https://]host:port", entry);
		}
		result.push_back(scheme + address);
	}
	return result;
}

string NormalizeEtcdPrefix(const string &prefix) {
	auto result = prefix;
	StringUtil::Trim(result);
	if (result.empty()) {
		throw InvalidInputException("skein_etcd_prefix cannot be empty: every key of the etcd would be a node");
	}
	if (result.back() != '/') {
		result += '/';
	}
	return result;
}

namespace {

string Base64(const string &text) {
	return Blob::ToBase64(string_t(text.data(), UnsafeNumericCast<uint32_t>(text.size())));
}

string FromBase64(const string &text) {
	return Blob::FromBase64(string_t(text.data(), UnsafeNumericCast<uint32_t>(text.size())));
}

//! etcd writes its 64-bit numbers as strings; a member that is not there is empty
string NumberText(const JsonValue &object, const string &key) {
	auto value = object.Find(key);
	if (!value || value->IsNull()) {
		return string();
	}
	return value->IsString() ? value->AsString() : std::to_string(value->AsInt64());
}

//! The first key after every key that starts with `prefix`
string PrefixEnd(const string &prefix) {
	auto end = prefix;
	while (!end.empty() && static_cast<uint8_t>(end.back()) == 0xFF) {
		end.pop_back();
	}
	if (end.empty()) {
		return string(1, '\0');
	}
	end.back() = static_cast<char>(static_cast<uint8_t>(end.back()) + 1);
	return end;
}

//! An address no other node can connect to: the node listens, and is not one others could use
bool Unroutable(const string &address) {
	auto host = address.substr(0, address.rfind(':'));
	return host == "0.0.0.0" || host == "::" || host == "[::]";
}

//! etcd answered with an error of its own, which another endpoint would repeat
class EtcdRefused : public IOException {
public:
	EtcdRefused(int status_p, const string &message) : IOException(message), status(status_p) {
	}
	int status;
};

//! A watch that hears nothing for this long is opened again, after what it watches was read: a connection that
//! died without a word does not keep changes from the node for longer
constexpr int WATCH_IDLE_MS = 60000;
//! While a watch is down, what it was on is read, and the watch tried again, at least this often
constexpr int WATCH_RETRY_MS = 2000;
//! More than etcd puts in one line of a watch of the keys of this
constexpr idx_t WATCH_LINE_LIMIT = 16 << 20;

//! What a watch says, on a thread of brpc, or on the one that opens the watch while it does
struct WatchCallbacks {
	//! What is watched was written or deleted
	std::function<void()> changed;
	//! The watch is over, which it is once and after everything else; `idle` when it only heard nothing for
	//! WATCH_IDLE_MS
	std::function<void(const string &error, bool idle)> ended;
};

//! Reads the answer of /v3/watch, which goes on for as long as the watch: a line of JSON for the watch as it is
//! created, and one for every change after it
class WatchReader : public brpc::ProgressiveReader {
public:
	explicit WatchReader(WatchCallbacks callbacks_p) : callbacks(std::move(callbacks_p)) {
	}

	butil::Status OnReadOnePart(const void *data, size_t length) override {
		buffer.append(static_cast<const char *>(data), length);
		bool changed = false;
		idx_t start = 0;
		try {
			for (auto end = buffer.find('\n', start); end != string::npos; end = buffer.find('\n', start)) {
				auto line = buffer.substr(start, end - start);
				start = end + 1;
				StringUtil::Trim(line);
				if (!line.empty()) {
					changed = Line(line) || changed;
				}
			}
			buffer.erase(0, start);
			if (buffer.size() > WATCH_LINE_LIMIT) {
				throw IOException("a line of the watch is longer than %llu bytes", WATCH_LINE_LIMIT);
			}
		} catch (std::exception &ex) {
			// (what changed before it is read again all the same: the watch that ends is opened after a read)
			refused = ErrorData(ex).RawMessage();
			return butil::Status(EINVAL, "%s", refused.c_str());
		}
		if (changed) {
			callbacks.changed();
		}
		return butil::Status::OK();
	}

	void OnEndOfMessage(const butil::Status &status) override {
		const bool idle = refused.empty() && status.error_code() == brpc::EPROGREADTIMEOUT;
		callbacks.ended(!refused.empty() ? refused : status.ok() ? "etcd ended the watch" : status.error_str(), idle);
		delete this;
	}

private:
	//! One answer of the watch; true when it tells of a change. Throws when it says that the watch is over.
	static bool Line(const string &line) {
		auto parsed = JsonValue::Parse(line);
		auto result = parsed.IsObject() ? parsed.Find("result") : nullptr;
		if (!result || !result->IsObject()) {
			auto error = parsed.IsObject() ? parsed.Find("error") : nullptr;
			auto message = error && error->IsObject() ? error->Find("message") : nullptr;
			throw IOException("the watch failed%s",
			                  message && message->IsString() ? ": " + message->AsString() : string());
		}
		auto canceled = result->Find("canceled");
		if (canceled && !canceled->IsNull() && canceled->AsBool()) {
			// (what it was to start at is compacted away, or the user may not read the keys)
			auto reason = result->Find("cancel_reason");
			auto compacted = NumberText(*result, "compact_revision");
			throw IOException("etcd canceled the watch%s",
			                  reason && reason->IsString() && !reason->AsString().empty() ? ": " + reason->AsString()
			                  : compacted.empty() || compacted == "0"
			                      ? string()
			                      : ": its start is compacted, up to revision " + compacted);
		}
		auto events = result->Find("events");
		return events && events->IsArray() && !events->AsArray().empty();
	}

	WatchCallbacks callbacks;
	//! What was read of a line that has not ended
	string buffer;
	//! Why this ended the watch itself; empty when it did not
	string refused;
};

//! The calls of the JSON gateway of etcd (v3.4 or later). Used by one thread.
class EtcdClient {
public:
	explicit EtcdClient(const EtcdConfig &config_p) : config(config_p), channels(config_p.endpoints.size()) {
		InitRpcRuntime();
	}

	//! The endpoint that answered last
	const string &Endpoint() const {
		return config.endpoints[current];
	}

	//! A lease of the configured time; its id
	string Grant() {
		auto response = Call("/v3/lease/grant", "{\"TTL\":" + std::to_string(config.ttl_seconds) + "}");
		auto id = NumberText(response, "ID");
		if (id.empty() || id == "0") {
			auto error = response.Find("error");
			throw IOException("etcd %s granted no lease%s", Endpoint(),
			                  error && error->IsString() ? ": " + error->AsString() : string());
		}
		return id;
	}

	//! false when etcd has no such lease (any more)
	bool KeepAlive(const string &lease) {
		auto response = Call("/v3/lease/keepalive", "{\"ID\":" + JsonQuote(lease) + "}");
		auto result = response.Find("result");
		if (!result || !result->IsObject()) {
			return false;
		}
		auto ttl = NumberText(*result, "TTL");
		return !ttl.empty() && ttl != "0";
	}

	void Revoke(const string &lease) {
		Call("/v3/lease/revoke", "{\"ID\":" + JsonQuote(lease) + "}");
	}

	void Put(const string &key, const string &value, const string &lease) {
		Call("/v3/kv/put", "{\"key\":" + JsonQuote(Base64(key)) + ",\"value\":" + JsonQuote(Base64(value)) +
		                       ",\"lease\":" + JsonQuote(lease) + "}");
	}

	//! One key: whether it is there, its value, when it was last written, and the revision etcd answered at
	struct KeyAt {
		bool found = false;
		string value;
		string mod_revision;
		string revision;
	};
	KeyAt Get(const string &key) {
		auto response = Call("/v3/kv/range", "{\"key\":" + JsonQuote(Base64(key)) + "}");
		KeyAt result;
		auto header = response.Find("header");
		result.revision = header && header->IsObject() ? NumberText(*header, "revision") : string();
		auto kvs = response.Find("kvs");
		if (kvs && kvs->IsArray() && !kvs->AsArray().empty()) {
			auto &kv = kvs->AsArray()[0];
			auto value = kv.Find("value");
			result.found = true;
			result.value = value && value->IsString() ? FromBase64(value->AsString()) : string();
			result.mod_revision = NumberText(kv, "mod_revision");
		}
		return result;
	}

	//! The keys that start with `prefix` and their values, in the order of the keys; at `revision` when it is
	//! given, so that what is read is what was there at once. `answered_at`: the revision etcd answered at.
	vector<std::pair<string, string>> Range(const string &prefix, const string &revision = string(),
	                                        string *answered_at = nullptr) {
		auto response =
		    Call("/v3/kv/range", "{\"key\":" + JsonQuote(Base64(prefix)) +
		                             ",\"range_end\":" + JsonQuote(Base64(PrefixEnd(prefix))) +
		                             (revision.empty() ? string() : ",\"revision\":" + JsonQuote(revision)) + "}");
		vector<std::pair<string, string>> result;
		if (answered_at) {
			auto header = response.Find("header");
			*answered_at = header && header->IsObject() ? NumberText(*header, "revision") : string();
		}
		auto kvs = response.Find("kvs");
		if (!kvs || !kvs->IsArray()) {
			return result;
		}
		for (auto &kv : kvs->AsArray()) {
			auto key = kv.Find("key");
			auto value = kv.Find("value");
			if (!key || !key->IsString()) {
				continue;
			}
			result.emplace_back(FromBase64(key->AsString()),
			                    value && value->IsString() ? FromBase64(value->AsString()) : string());
		}
		return result;
	}

	//! Writes and deletes `changes` (keys as etcd has them) in one transaction, if `guard` is still as `seen` read
	//! it. Returns the revision it was written at; empty when the guard changed meanwhile and nothing was written.
	string Txn(const string &guard, const KeyAt &seen, const vector<ConfigChange> &changes) {
		string body = "{\"compare\":[{\"key\":" + JsonQuote(Base64(guard)) + ",\"result\":\"EQUAL\",";
		body += seen.found ? "\"target\":\"MOD\",\"mod_revision\":" + JsonQuote(seen.mod_revision)
		                   : string("\"target\":\"VERSION\",\"version\":\"0\"");
		body += "}],\"success\":[";
		bool first = true;
		for (auto &change : changes) {
			body += first ? "" : ",";
			first = false;
			body += change.remove ? "{\"requestDeleteRange\":{\"key\":" + JsonQuote(Base64(change.key)) + "}}"
			                      : "{\"requestPut\":{\"key\":" + JsonQuote(Base64(change.key)) +
			                            ",\"value\":" + JsonQuote(Base64(change.value)) + "}}";
		}
		body += "]}";
		auto response = Call("/v3/kv/txn", body);
		// (a transaction whose comparison failed has no "succeeded" at all: false is not written)
		auto succeeded = response.Find("succeeded");
		if (!succeeded || succeeded->IsNull() || !succeeded->AsBool()) {
			return string();
		}
		auto header = response.Find("header");
		auto revision = header && header->IsObject() ? NumberText(*header, "revision") : string();
		if (revision.empty()) {
			throw IOException("etcd %s: the answer to a transaction has no revision", Endpoint());
		}
		return revision;
	}

	//! Watches `key`, or the keys from it up to `range_end` when that is given, for what is written and deleted
	//! after the revision `after` (from now on when it is empty). Returns once etcd took the call; what the watch
	//! says after that, `callbacks` are called with, maybe before this returns. Throws when no endpoint took it:
	//! no callback is called then.
	void Watch(const string &key, const string &range_end, const string &after, WatchCallbacks callbacks) {
		string body = "{\"create_request\":{\"key\":" + JsonQuote(Base64(key));
		if (!range_end.empty()) {
			body += ",\"range_end\":" + JsonQuote(Base64(range_end));
		}
		if (!after.empty()) {
			body += ",\"start_revision\":" + JsonQuote(std::to_string(std::stoull(after) + 1));
		}
		body += "}}";
		auto reader = make_uniq<WatchReader>(std::move(callbacks));
		Call("/v3/watch", body, reader.get());
		// (brpc has it now, and it deletes itself when the watch ends)
		reader.release();
	}

private:
	//! POSTs `body` to `path` of the first endpoint that takes it, with the token of the configured user. Throws
	//! IOException with what etcd said, or with why none of the endpoints could be reached. With `stream` the
	//! answer is one that goes on: nothing is returned, and `stream` is given what etcd sends.
	JsonValue Call(const string &path, const string &body, WatchReader *stream = nullptr) {
		if (config.user.empty()) {
			return Post(path, body, string(), stream);
		}
		if (token.empty()) {
			Authenticate();
		}
		try {
			return Post(path, body, token, stream);
		} catch (EtcdRefused &refused) {
			// the token ran out, or is one of an etcd that restarted
			if (refused.status != 401) {
				throw;
			}
		}
		Authenticate();
		return Post(path, body, token, stream);
	}

	void Authenticate() {
		token.clear();
		auto response =
		    Post("/v3/auth/authenticate",
		         "{\"name\":" + JsonQuote(config.user) + ",\"password\":" + JsonQuote(config.password) + "}", string());
		auto found = response.Find("token");
		if (!found || !found->IsString() || found->AsString().empty()) {
			throw IOException("etcd %s gave no token to user \"%s\"", Endpoint(), config.user);
		}
		token = found->AsString();
	}

	brpc::Channel &Channel(idx_t index) {
		if (!channels[index]) {
			auto &endpoint = config.endpoints[index];
			brpc::ChannelOptions options;
			options.protocol = brpc::PROTOCOL_HTTP;
			options.connect_timeout_ms = ETCD_TIMEOUT_MS;
			options.timeout_ms = ETCD_TIMEOUT_MS;
			options.max_retry = 0;
			if (StringUtil::StartsWith(endpoint, "https://")) {
				auto &ssl = *options.mutable_ssl_options();
				ssl.protocols = "TLSv1.2,TLSv1.3";
				auto host = endpoint.substr(strlen("https://"));
				ssl.sni_name = host.substr(0, host.rfind(':'));
				if (!config.ca_file.empty()) {
					ssl.verify.verify_depth = 4;
					ssl.verify.verify_mode = brpc::VerifyMode::VERIFY_PEER;
					ssl.verify.ca_file_path = config.ca_file;
				}
			}
			auto channel = make_uniq<brpc::Channel>();
			if (channel->Init(endpoint.c_str(), &options) != 0) {
				throw IOException("skein: cannot reach etcd %s: its address does not resolve%s", endpoint,
				                  config.ca_file.empty() || !StringUtil::StartsWith(endpoint, "https://")
				                      ? string()
				                      : ", or OpenSSL does not take skein_etcd_ca_file");
			}
			channels[index] = std::move(channel);
		}
		return *channels[index];
	}

	JsonValue Post(const string &path, const string &body, const string &authorization, WatchReader *stream = nullptr) {
		string unreachable;
		for (idx_t attempt = 0; attempt < config.endpoints.size(); attempt++) {
			auto index = (current + attempt) % config.endpoints.size();
			auto &endpoint = config.endpoints[index];
			brpc::Controller cntl;
			string answer;
			try {
				auto &channel = Channel(index);
				cntl.set_timeout_ms(ETCD_TIMEOUT_MS);
				cntl.http_request().uri() = endpoint + path;
				cntl.http_request().set_method(brpc::HTTP_METHOD_POST);
				cntl.http_request().set_content_type("application/json");
				if (!authorization.empty()) {
					cntl.http_request().SetHeader("Authorization", authorization);
				}
				cntl.request_attachment().append(body);
				if (stream) {
					// the call ends with the head of the answer, which etcd sends as it creates the watch
					cntl.response_will_be_read_progressively();
					cntl.set_progressive_read_timeout_ms(WATCH_IDLE_MS);
				}
				channel.CallMethod(nullptr, &cntl, nullptr, nullptr, nullptr);
				answer = cntl.response_attachment().to_string();
			} catch (IOException &ex) {
				unreachable += (unreachable.empty() ? "" : "; ") + ErrorData(ex).RawMessage();
				continue;
			}
			if (cntl.Failed()) {
				const auto status = cntl.http_response().status_code();
				if (cntl.ErrorCode() != brpc::EHTTP || status >= 500) {
					// not there, or not able to answer now (no leader): another endpoint may be
					channels[index].reset();
					unreachable += (unreachable.empty() ? "" : "; ") +
					               (cntl.ErrorCode() == brpc::EHTTP
					                    ? "etcd " + endpoint + ": " + RefusalText(answer, status)
					                    : "skein: cannot reach etcd " + endpoint + ": " + cntl.ErrorText());
					continue;
				}
				current = index;
				throw EtcdRefused(status, "etcd " + endpoint + ": " + RefusalText(answer, status));
			}
			current = index;
			if (stream) {
				cntl.ReadProgressiveAttachmentBy(stream);
				return JsonValue();
			}
			try {
				return JsonValue::Parse(answer);
			} catch (std::exception &) {
				throw IOException("etcd %s: the answer to %s is not JSON; is this the client port of an etcd?",
				                  endpoint, path);
			}
		}
		throw IOException(unreachable);
	}

	//! What etcd says in the body of an answer that is an error
	static string RefusalText(const string &answer, int status) {
		try {
			auto parsed = JsonValue::Parse(answer);
			for (auto key : {"message", "error"}) {
				auto found = parsed.IsObject() ? parsed.Find(key) : nullptr;
				if (found && found->IsString() && !found->AsString().empty()) {
					return found->AsString();
				}
			}
		} catch (std::exception &) {
			// not JSON: whatever answers there is no etcd
		}
		return "HTTP " + std::to_string(status);
	}

	const EtcdConfig &config;
	vector<unique_ptr<brpc::Channel>> channels;
	idx_t current = 0;
	string token;
};

//! What a node writes under its key
//! Errors of the configuration a node tells of in its key, and how much of each
constexpr idx_t MEMBER_ERRORS = 16;
constexpr idx_t MEMBER_ERROR_LENGTH = 300;

//! What a node writes under its key: who it is, whether it is leaving, and what of the configuration it applied
string MemberValue(const string &address, const string &node_id, bool draining, const ConfigApplier *applier) {
	cascades::JsonWriter writer;
	writer.BeginObject();
	writer.Key("address");
	writer.String(address);
	writer.Key("node_id");
	writer.String(node_id);
	writer.Key("skein_version");
	writer.String(SKEIN_VERSION);
	if (draining) {
		writer.Key("draining");
		writer.Boolean(true);
	}
	auto status = applier ? applier->Status() : ConfigStatus();
	if (!status.source.empty()) {
		writer.Key("config");
		writer.BeginObject();
		writer.Key("generation");
		writer.String(status.generation);
		writer.Key("revision");
		// (what a cache holds was current when the node last reached etcd, not now)
		writer.String(status.source == "etcd" ? status.revision : string());
		writer.Key("failed");
		writer.Integer(status.failed);
		writer.Key("errors");
		writer.BeginObject();
		idx_t told = 0;
		for (auto &item : applier->Items()) {
			if (item.state != ConfigItemState::FAILED || told >= MEMBER_ERRORS) {
				continue;
			}
			told++;
			writer.Key(item.key);
			writer.String(item.error.substr(0, MEMBER_ERROR_LENGTH));
		}
		writer.EndObject();
		writer.EndObject();
	}
	writer.EndObject();
	return writer.Text();
}

//! The node of a key under the prefix; false for a key that is none (somebody else's, or damaged)
bool ParseMember(const string &prefix, const string &key, const string &value, ClusterMember &member) {
	try {
		member.address = key.substr(prefix.size());
		if (ParseNodeList(member.address).size() != 1) {
			return false;
		}
		auto parsed = JsonValue::Parse(value);
		if (!parsed.IsObject()) {
			return false;
		}
		for (auto &field :
		     {std::make_pair("node_id", &member.node_id), std::make_pair("skein_version", &member.skein_version)}) {
			auto found = parsed.Find(field.first);
			*field.second = found && found->IsString() ? found->AsString() : string();
		}
		auto draining = parsed.Find("draining");
		member.draining = draining && !draining->IsNull() && !draining->IsString() && draining->AsBool();
		auto applied = parsed.Find("config");
		if (applied && applied->IsObject()) {
			member.has_config = true;
			auto generation = applied->Find("generation");
			member.config_generation = generation && generation->IsString() ? generation->AsString() : string();
			member.config_revision = NumberText(*applied, "revision");
			auto failed = NumberText(*applied, "failed");
			member.config_failed = failed.empty() ? 0 : std::stoull(failed);
			auto errors = applied->Find("errors");
			if (errors && errors->IsObject()) {
				for (auto &entry : errors->Members()) {
					member.config_errors.emplace_back(entry.first,
					                                  entry.second.IsString() ? entry.second.AsString() : string());
				}
			}
		}
		return true;
	} catch (std::exception &) {
		return false;
	}
}

//! Set on the thread of a membership: the statements it runs to apply the configuration do not wait for it
thread_local bool on_config_thread = false;

} // namespace

struct EtcdMembership::State : public enable_shared_from_this<EtcdMembership::State> {
	explicit State(EtcdConfig config_p) : config(std::move(config_p)), client(config) {
	}

	const EtcdConfig config;

	// The thread's own
	EtcdClient client;
	string lease;

	mutable std::mutex lock;
	std::condition_variable wake;
	bool stop = false;
	//! Rounds asked for and rounds that ended: Sync waits for the one it asked for
	idx_t requested = 0;
	idx_t done = 0;
	//! The same for the configuration, applied after the membership round: statements wait for it (WaitForConfig)
	idx_t config_requested = 0;
	idx_t config_done = 0;
	//! The thread is running statements to apply the configuration; Shutdown does not wait for it then
	bool applying = false;
	//! Shutdown left the thread to end by itself: it takes the key out of etcd as it does
	bool revoke_on_exit = false;
	//! The connections the thread has open to apply the configuration
	idx_t own_connections = 0;
	//! The last connection of anybody else closed: the configuration is not applied until one opens. Whoever
	//! closes it may be ending the process, and a statement must not run under that.
	bool unused = false;
	string address;
	string node_id;
	bool draining = false;
	vector<ClusterMember> members;
	EtcdStatus status;
	std::thread thread;
	//! The thread's own: what this node's key holds, as it was last written with the lease it has
	string written;

	//! The configuration; null without skein_etcd_config_prefix. Its snapshot is the thread's own.
	shared_ptr<ConfigApplier> applier;
	bool have_snapshot = false;
	ConfigSnapshot snapshot;
	string snapshot_source;

	//! A watch on etcd, which says at once that the keys it is on changed: they are read when it does, and not
	//! every so often. While a watch is down they are read as they were before there was one, at the interval of
	//! the rounds, and each read that works tries to open it again. Under the lock.
	struct Watch {
		//! The watch that counts: one opened before it says nothing any more
		idx_t opened = 0;
		bool up = false;
		//! The keys changed, or may have while no watch was up: they are to be read
		bool changed = false;
		//! Why it is down; empty for one that is up, or was never opened
		string error;
	};
	//! On the keys of the nodes, and on the generation of the configuration
	Watch member_watch;
	Watch config_watch;
	//! A watch broke: the thread looks at when its next round is, which is sooner now
	bool watch_broke = false;
	//! The thread's own: a read that was due failed, and the next round reads whatever the watch says. (What the
	//! watch told of is told once.)
	bool members_unread = false;
	bool config_unread = false;

	void Run();
	//! Keeps the lease of this node alive and, when `read` is set or the key had to be written, reads the nodes
	void Round(const string &address, const string &node_id, bool read);
	//! What this node's key is to hold now
	string OwnValue();
	//! Applies the configuration, after reading it when `ask` is set and it changed
	void ConfigRound(bool ask);
	//! Opens `watch` on `key` (and the keys up to `range_end`) for what changes after `revision`, unless it is up
	void OpenWatch(Watch State::*watch, const string &key, const string &range_end, const string &revision);
	void WriteCache() const;
	bool ReadCache(ConfigSnapshot &cached) const;
	//! Asks for a round and waits for its membership part
	void Sync();
	void WaitForConfig();
	void RevokeLease();
};

void EtcdMembership::State::OpenWatch(Watch State::*which, const string &key, const string &range_end,
                                      const string &revision) {
	idx_t opened;
	{
		std::lock_guard<std::mutex> guard(lock);
		auto &watch = this->*which;
		if (watch.up || stop) {
			return;
		}
		// (up before it is opened: it may say something before Watch returns)
		opened = ++watch.opened;
		watch.up = true;
		watch.error.clear();
	}
	// (the watch may outlive this, for as long as it takes to hear that it is over)
	weak_ptr<State> weak = shared_from_this();
	WatchCallbacks callbacks;
	callbacks.changed = [weak, which, opened]() {
		auto state = weak.lock();
		if (!state) {
			return;
		}
		std::lock_guard<std::mutex> guard(state->lock);
		auto &watch = (*state).*which;
		if (watch.opened == opened) {
			watch.changed = true;
			state->wake.notify_all();
		}
	};
	callbacks.ended = [weak, which, opened](const string &error, bool idle) {
		auto state = weak.lock();
		if (!state) {
			return;
		}
		std::lock_guard<std::mutex> guard(state->lock);
		auto &watch = (*state).*which;
		if (watch.opened != opened) {
			return;
		}
		watch.up = false;
		if (idle) {
			// nothing is wrong: read now, and watch again from there
			watch.changed = true;
		} else {
			// (read at the next round, which is WATCH_RETRY_MS after the last at most: an etcd that ends every
			// watch is not asked without a pause)
			watch.error = "the watch of etcd ended: " + error;
			state->watch_broke = true;
		}
		state->wake.notify_all();
	};
	try {
		client.Watch(key, range_end, revision, std::move(callbacks));
	} catch (std::exception &ex) {
		std::lock_guard<std::mutex> guard(lock);
		auto &watch = this->*which;
		watch.up = false;
		watch.error = "etcd is not watched: " + ErrorData(ex).RawMessage();
	}
}

string EtcdMembership::State::OwnValue() {
	string self, self_id;
	bool leaving;
	{
		std::lock_guard<std::mutex> guard(lock);
		self = address;
		self_id = node_id;
		leaving = draining;
	}
	return MemberValue(self, self_id, leaving, applier.get());
}

void EtcdMembership::State::Round(const string &self, const string &self_id, bool read_members) {
	string error;
	bool registers = config.register_node && !self.empty();
	if (registers && Unroutable(self)) {
		registers = false;
		error = "this node listens on " + self +
		        ", which is no address other nodes can connect to, and is not "
		        "registered: set skein_listen_address to one";
	}
	vector<ClusterMember> found;
	bool read = false;
	bool present = false;
	string revision;
	try {
		const auto key = config.prefix + self;
		// (twice when the key is gone though the lease is there: somebody deleted it)
		for (idx_t pass = 0; pass < 2 && !read; pass++) {
			bool wrote = false;
			if (registers) {
				if (!lease.empty() && pass == 0 && !client.KeepAlive(lease)) {
					lease.clear();
				}
				// (also when what the node says of itself changed: it drains, or applied another configuration)
				const auto value = OwnValue();
				if (lease.empty() || pass == 1 || value != written) {
					if (lease.empty()) {
						lease = client.Grant();
					}
					try {
						client.Put(key, value, lease);
						written = value;
						wrote = true;
					} catch (std::exception &) {
						// whatever is wrong with the lease, the next round takes a new one
						lease.clear();
						throw;
					}
				}
			}
			if (!read_members && !wrote) {
				// the watch would have said so if the nodes were others than those last read
				break;
			}
			read_members = true;
			found.clear();
			present = false;
			for (auto &kv : client.Range(config.prefix, string(), &revision)) {
				ClusterMember member;
				if (!ParseMember(config.prefix, kv.first, kv.second, member)) {
					continue;
				}
				present = present || member.address == self;
				found.push_back(std::move(member));
			}
			read = !registers || present;
		}
		if (read_members && !read) {
			throw IOException("etcd %s: the key of this node, %s, is not there after it was written", client.Endpoint(),
			                  key);
		}
	} catch (std::exception &ex) {
		error = ErrorData(ex).RawMessage();
	}
	members_unread = read_members && !read;
	if (read) {
		// (from what was read on: nothing that changes between the read and the watch is missed)
		OpenWatch(&State::member_watch, config.prefix, PrefixEnd(config.prefix), revision);
	}
	std::lock_guard<std::mutex> guard(lock);
	status.endpoint = client.Endpoint();
	status.error = error;
	status.lease_id = lease;
	if (read) {
		// (what could not be read stays as it was last read: etcd being away takes no node from the statements)
		members = std::move(found);
		status.registered = registers && present;
		status.refreshed = true;
		status.last_refresh = Timestamp::GetCurrentTimestamp();
	}
	status.members = members.size();
}

void EtcdMembership::State::Run() {
	using Clock = std::chrono::steady_clock;
	const auto interval = std::chrono::milliseconds(MaxValue<idx_t>(config.ttl_seconds * 1000 / 3, 500));
	const auto poll = std::chrono::milliseconds(MaxValue<idx_t>(config.config_poll_ms, MIN_ETCD_CONFIG_POLL_MS));
	const auto retry = std::chrono::milliseconds(WATCH_RETRY_MS);
	// When the last round ended, and the last look at the configuration. (The first of each is asked for.)
	auto last_round = Clock::now();
	auto last_poll = Clock::now();
	on_config_thread = true;
	std::unique_lock<std::mutex> guard(lock);
	while (!stop) {
		const auto round = requested;
		const bool asked = requested > done;
		const auto config_round = config_requested;
		const bool config_asked = config_requested > config_done;
		const auto self = address;
		const auto self_id = node_id;
		// what a watch that is up did not tell of is as it was last read
		const bool members_changed = member_watch.changed;
		const bool config_changed = config_watch.changed;
		const bool read_members = asked || members_changed || !member_watch.up || members_unread;
		const bool read_config = config_asked || config_changed || !config_watch.up || config_unread;
		// (a watch that is down is tried again sooner than the lease needs a round)
		const auto round_every = member_watch.up ? interval : MinValue(interval, retry);
		const auto poll_every = config_watch.up ? poll : MinValue(poll, retry);
		member_watch.changed = false;
		config_watch.changed = false;
		watch_broke = false;
		guard.unlock();
		const auto now = Clock::now();
		// (a node that applied another configuration says so in its key)
		const bool republish = applier && !lease.empty() && OwnValue() != written;
		const bool member_due = asked || members_changed || republish || now >= last_round + round_every;
		if (member_due) {
			Round(self, self_id, read_members);
			last_round = Clock::now();
			// (before the configuration: the SET that waits for this must not wait for statements, which may need
			// the worker it runs on)
			guard.lock();
			done = round;
			wake.notify_all();
			guard.unlock();
		}
		guard.lock();
		if (!stop && !unused && applier && (now >= last_poll + poll_every || config_asked || config_changed)) {
			applying = true;
			guard.unlock();
			ConfigRound(read_config);
			last_poll = Clock::now();
			// (what the node applied goes into its key at once: whoever changed the configuration waits for it)
			const bool tell = !lease.empty() && OwnValue() != written;
			guard.lock();
			applying = false;
			config_done = MaxValue(config_done, config_round);
			wake.notify_all();
			if (tell && !stop) {
				continue;
			}
		}
		if (stop) {
			break;
		}
		auto until = last_round + (member_watch.up ? interval : MinValue(interval, retry));
		if (applier) {
			until = MinValue(until, last_poll + (config_watch.up ? poll : MinValue(poll, retry)));
		}
		wake.wait_until(guard, until, [&]() {
			return stop || requested > done || config_requested > config_done || member_watch.changed ||
			       config_watch.changed || watch_broke;
		});
	}
	if (revoke_on_exit) {
		guard.unlock();
		RevokeLease();
	}
}

void EtcdMembership::State::ConfigRound(bool ask) {
	if (!ask && have_snapshot && snapshot_source == "etcd") {
		// the watch would have said so if the generation were another: what failed is tried again, and the
		// settings are looked at for changes made on the node
		applier->Apply(snapshot, snapshot_source);
		return;
	}
	string error;
	try {
		const auto generation_key = config.config_prefix + "generation";
		auto generation = client.Get(generation_key);
		const auto revision = generation.found ? generation.mod_revision : string("none");
		if (!have_snapshot || snapshot_source != "etcd" || revision != snapshot.generation_revision) {
			ConfigSnapshot read;
			read.generation = generation.found ? generation.value : string();
			read.generation_revision = revision;
			for (auto &kv : client.Range(config.config_prefix, generation.revision)) {
				if (kv.first != generation_key) {
					read.keys[kv.first.substr(config.config_prefix.size())] = kv.second;
				}
			}
			snapshot = std::move(read);
			snapshot_source = "etcd";
			have_snapshot = true;
			WriteCache();
		}
		config_unread = false;
		// (from what was read on: nothing that changes between the read and the watch is missed)
		OpenWatch(&State::config_watch, generation_key, string(), generation.revision);
	} catch (std::exception &ex) {
		// (a revision compacted between the two reads is read again at the next poll)
		config_unread = true;
		error = ErrorData(ex).RawMessage();
		ConfigSnapshot cached;
		if (!have_snapshot && ReadCache(cached)) {
			snapshot = std::move(cached);
			snapshot_source = "cache";
			have_snapshot = true;
		}
	}
	applier->Polled(error);
	if (have_snapshot) {
		applier->Apply(snapshot, snapshot_source);
	}
}

void EtcdMembership::State::WriteCache() const {
	if (config.config_cache.empty()) {
		return;
	}
	cascades::JsonWriter writer;
	writer.BeginObject();
	writer.Key("generation");
	writer.String(snapshot.generation);
	writer.Key("generation_revision");
	writer.String(snapshot.generation_revision);
	writer.Key("keys");
	writer.BeginObject();
	for (auto &entry : snapshot.keys) {
		writer.Key(entry.first);
		writer.String(entry.second);
	}
	writer.EndObject();
	writer.EndObject();
	// written aside and renamed: a node that stops while writing leaves the last whole one
	const auto temporary = config.config_cache + ".tmp";
	{
		std::ofstream file(temporary, std::ios::binary | std::ios::trunc);
		file << writer.Text();
		if (!file) {
			return;
		}
	}
	std::rename(temporary.c_str(), config.config_cache.c_str());
}

bool EtcdMembership::State::ReadCache(ConfigSnapshot &cached) const {
	if (config.config_cache.empty()) {
		return false;
	}
	std::ifstream file(config.config_cache, std::ios::binary);
	if (!file) {
		return false;
	}
	std::stringstream content;
	content << file.rdbuf();
	try {
		auto parsed = JsonValue::Parse(content.str());
		auto text = [&](const char *key) {
			auto found = parsed.Find(key);
			return found && found->IsString() ? found->AsString() : string();
		};
		cached.generation = text("generation");
		cached.generation_revision = text("generation_revision");
		auto keys = parsed.Find("keys");
		if (!keys || !keys->IsObject()) {
			return false;
		}
		for (auto &member : keys->Members()) {
			if (member.second.IsString()) {
				cached.keys[member.first] = member.second.AsString();
			}
		}
		return true;
	} catch (std::exception &) {
		return false;
	}
}

void EtcdMembership::State::Sync() {
	std::unique_lock<std::mutex> guard(lock);
	const auto round = ++requested;
	if (applier) {
		config_requested++;
	}
	wake.notify_all();
	wake.wait(guard, [&]() { return stop || done >= round; });
}

void EtcdMembership::State::WaitForConfig() {
	if (on_config_thread) {
		return;
	}
	std::unique_lock<std::mutex> guard(lock);
	const auto round = config_requested;
	wake.wait(guard, [&]() { return stop || config_done >= round; });
}

EtcdMembership::EtcdMembership(EtcdConfig config, weak_ptr<DatabaseInstance> db)
    : state(make_shared_ptr<State>(std::move(config))) {
	state->status.prefix = state->config.prefix;
	state->status.endpoint = state->config.endpoints.front();
	if (!state->config.config_prefix.empty()) {
		state->applier = make_shared_ptr<ConfigApplier>(std::move(db), state->config.node_id);
	}
	state->requested = 1;
	state->config_requested = state->applier ? 1 : 0;
	auto shared = state;
	state->thread = std::thread([shared]() { shared->Run(); });
	std::unique_lock<std::mutex> guard(state->lock);
	state->wake.wait(guard, [&]() { return state->done >= 1; });
}

EtcdMembership::~EtcdMembership() {
	Shutdown();
}

void EtcdMembership::Shutdown() {
	bool detach;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		if (state->stop) {
			return;
		}
		state->stop = true;
		// The thread let go of the last reference to the database while applying the configuration, or it is
		// running statements: it ends by itself once it is back in its loop, which sees stop. Joining it there
		// could wait for ever: a statement that ends may stop and restart the workers of the scheduler, one of
		// which may be this, in a SET.
		detach = state->thread.get_id() == std::this_thread::get_id() || state->applying;
		state->revoke_on_exit = detach;
	}
	state->wake.notify_all();
	if (detach) {
		state->thread.detach();
		return;
	}
	if (state->thread.joinable()) {
		state->thread.join();
	}
	state->RevokeLease();
}

void EtcdMembership::State::RevokeLease() {
	if (!lease.empty()) {
		try {
			// the key goes with its lease: the other nodes stop listing this one at their next read
			client.Revoke(lease);
		} catch (std::exception &) {
			// etcd is away: the lease runs out by itself
		}
	}
}

shared_ptr<EtcdMembership> EtcdMembership::Get(DatabaseInstance &db) {
	return db.GetObjectCache().Get<EtcdMembership>(ObjectType());
}

void EtcdMembership::Start(DatabaseInstance &db, EtcdConfig config) {
	Stop(db);
	db.GetObjectCache().Put(ObjectType(), make_shared_ptr<EtcdMembership>(std::move(config), db.shared_from_this()));
}

void EtcdMembership::Stop(DatabaseInstance &db) {
	// stopped outside the lock of the cache, which deleting it there would hold (see Shutdown)
	auto running = Get(db);
	db.GetObjectCache().Delete(ObjectType());
	if (running) {
		running->Shutdown();
	}
}

void EtcdMembership::Listening(const string &address, const string &node_id) {
	{
		std::lock_guard<std::mutex> guard(state->lock);
		state->address = address;
		state->node_id = node_id;
		state->status.address = address;
	}
	if (state->applier) {
		state->applier->SetNodeId(node_id);
	}
	state->Sync();
}

void EtcdMembership::WaitForConfig() const {
	state->WaitForConfig();
}

namespace {

//! Holds a statement until the configuration it is to run with is applied. In QueryBegin, on the thread of the
//! connection, which is no worker of the scheduler.
struct ConfigGate : public ClientContextState {
	static constexpr const char *KEY = "skein_etcd_config_gate";
	void QueryBegin(ClientContext &context) override {
		auto membership = EtcdMembership::Get(*context.db);
		if (membership && membership->Config()) {
			membership->WaitForConfig();
		}
	}
	//! Set when the connection is the last to close: its end waits for the configuration that is being applied.
	//! (Here and not as it closes: the list of connections is locked then, and applying opens one.)
	shared_ptr<EtcdMembership> closing;
	~ConfigGate() override {
		if (closing) {
			closing->WaitForApplied();
		}
	}
};

class ConfigGateCallback : public ExtensionCallback {
public:
	void OnConnectionOpened(ClientContext &context) override {
		EtcdMembership::GateStatements(context);
		if (auto membership = EtcdMembership::Get(*context.db)) {
			membership->ConnectionOpened(on_config_thread);
		}
	}
	void OnConnectionClosed(ClientContext &context) override {
		if (auto membership = EtcdMembership::Get(*context.db)) {
			const auto remaining = ConnectionManager::Get(*context.db).GetConnectionCount();
			if (membership->ConnectionClosed(on_config_thread, remaining)) {
				if (auto gate = context.registered_state->Get<ConfigGate>(ConfigGate::KEY)) {
					gate->closing = membership;
				}
			}
		}
	}
};

} // namespace

void EtcdMembership::ConnectionOpened(bool own) {
	std::lock_guard<std::mutex> guard(state->lock);
	if (own) {
		state->own_connections++;
	} else {
		state->unused = false;
	}
}

bool EtcdMembership::ConnectionClosed(bool own, idx_t remaining) {
	std::lock_guard<std::mutex> guard(state->lock);
	if (own) {
		state->own_connections--;
		return false;
	}
	// (the one that closes is counted)
	if (remaining > state->own_connections + 1) {
		return false;
	}
	state->unused = true;
	return true;
}

void EtcdMembership::WaitForApplied() {
	std::unique_lock<std::mutex> guard(state->lock);
	// (not for ever: a statement that hangs must not keep the connection from ending)
	state->wake.wait_for(guard, std::chrono::seconds(30), [&]() { return !state->applying; });
}

void EtcdMembership::GateStatements(ClientContext &context) {
	context.registered_state->GetOrCreate<ConfigGate>(ConfigGate::KEY);
}

void EtcdMembership::RegisterConfigGate(DBConfig &config) {
	ExtensionCallback::Register(config, make_shared_ptr<ConfigGateCallback>());
}

shared_ptr<ConfigApplier> EtcdMembership::Config() const {
	return state->applier;
}

const string &EtcdMembership::ConfigPrefix() const {
	return state->config.config_prefix;
}

bool EtcdMembership::HasUser() const {
	return !state->config.user.empty();
}

vector<ClusterMember> EtcdMembership::Members() const {
	std::lock_guard<std::mutex> guard(state->lock);
	return state->members;
}

void EtcdMembership::SetDraining(bool draining) {
	{
		std::lock_guard<std::mutex> guard(state->lock);
		state->draining = draining;
	}
	state->Sync();
}

ConfigWritten EtcdMembership::WriteConfig(const vector<ConfigChange> &changes, const string &expect, bool replace,
                                          bool own_credentials, const string &user, const string &password) const {
	const auto &prefix = state->config.config_prefix;
	if (prefix.empty()) {
		throw InvalidInputException("skein: this process has no configuration in etcd to write to: set "
		                            "skein_etcd_config_prefix before skein_etcd_endpoints");
	}
	// (a client of the thread that writes, with the writer's rights: the node's own may only read)
	EtcdConfig writer = state->config;
	if (own_credentials) {
		writer.user = user;
		writer.password = password;
	}
	EtcdClient client(writer);
	const auto generation_key = prefix + "generation";
	// (again when somebody else wrote between the read and the transaction, unless the writer said what it expects)
	for (idx_t attempt = 0; attempt < 8; attempt++) {
		auto seen = client.Get(generation_key);
		const auto current = seen.found ? seen.value : string();
		if (!expect.empty() && current != expect) {
			throw InvalidInputException("skein: the configuration is at generation %s, not %s: somebody changed it "
			                            "meanwhile",
			                            current.empty() ? "(none)" : current, expect);
		}
		ConfigWritten written;
		// the next number, or 1 after whatever text somebody wrote by hand
		written.generation = "1";
		if (!current.empty() && current.size() < 19 && current.find_first_not_of("0123456789") == string::npos) {
			written.generation = std::to_string(std::stoull(current) + 1);
		}
		vector<ConfigChange> all;
		std::set<string> kept;
		for (auto &change : changes) {
			if (change.key.empty() || change.key == "generation") {
				throw InvalidInputException("skein: \"%s\" is no key of the configuration", change.key);
			}
			ConfigChange absolute = change;
			absolute.key = prefix + change.key;
			// (as the transaction finds it: whoever changes the key meanwhile changes the generation too)
			if (change.remove && change.has_to_exist && !client.Get(absolute.key).found) {
				throw InvalidInputException("skein: the configuration of the cluster has no %s", change.key);
			}
			kept.insert(absolute.key);
			all.push_back(std::move(absolute));
		}
		if (replace) {
			for (auto &kv : client.Range(prefix, seen.revision)) {
				if (kv.first != generation_key && !kept.count(kv.first)) {
					ConfigChange gone;
					gone.key = kv.first;
					gone.remove = true;
					all.push_back(std::move(gone));
				}
			}
		}
		ConfigChange next;
		next.key = generation_key;
		next.value = written.generation;
		all.push_back(std::move(next));
		written.revision = client.Txn(generation_key, seen, all);
		if (!written.revision.empty()) {
			return written;
		}
	}
	throw IOException("skein: the configuration in etcd keeps changing under this change: try again");
}

EtcdStatus EtcdMembership::Status() const {
	std::lock_guard<std::mutex> guard(state->lock);
	auto status = state->status;
	status.watching = state->member_watch.up && (!state->applier || state->config_watch.up);
	for (auto watch : {&state->member_watch, &state->config_watch}) {
		if (status.error.empty()) {
			status.error = watch->error;
		}
	}
	return status;
}

namespace {

struct RowsState : public GlobalTableFunctionState {
	vector<vector<Value>> rows;
	idx_t next = 0;
};

void RowsFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<RowsState>();
	idx_t count = 0;
	for (; state.next < state.rows.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		for (idx_t column = 0; column < output.ColumnCount(); column++) {
			output.data[column].SetValue(count, state.rows[state.next][column]);
		}
	}
	output.SetChildCardinality(count);
}

unique_ptr<FunctionData> Bind(const child_list_t<LogicalType> &columns, vector<LogicalType> &types,
                              vector<Identifier> &names) {
	for (auto &column : columns) {
		names.emplace_back(column.first);
		types.push_back(column.second);
	}
	return make_uniq<TableFunctionData>();
}

unique_ptr<FunctionData> ClusterMembersBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                            vector<Identifier> &names) {
	return Bind({{"address", LogicalType::VARCHAR},
	             {"node_id", LogicalType::VARCHAR},
	             {"skein_version", LogicalType::VARCHAR},
	             {"self", LogicalType::BOOLEAN},
	             {"draining", LogicalType::BOOLEAN},
	             {"config_generation", LogicalType::VARCHAR},
	             {"config_failed", LogicalType::UBIGINT}},
	            types, names);
}

unique_ptr<GlobalTableFunctionState> ClusterMembersInit(ClientContext &context, TableFunctionInitInput &) {
	auto state = make_uniq<RowsState>();
	auto membership = EtcdMembership::Get(*context.db);
	if (membership) {
		const auto self = membership->Status().address;
		for (auto &member : membership->Members()) {
			// (NULL for a node that applies no configuration)
			state->rows.push_back(
			    {Value(member.address), Value(member.node_id), Value(member.skein_version),
			     Value::BOOLEAN(member.address == self), Value::BOOLEAN(member.draining),
			     member.has_config ? Value(member.config_generation) : Value(LogicalType::VARCHAR),
			     member.has_config ? Value::UBIGINT(member.config_failed) : Value(LogicalType::UBIGINT)});
		}
	}
	return std::move(state);
}

unique_ptr<FunctionData> EtcdStatusBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                        vector<Identifier> &names) {
	return Bind({{"endpoint", LogicalType::VARCHAR},
	             {"prefix", LogicalType::VARCHAR},
	             {"address", LogicalType::VARCHAR},
	             {"registered", LogicalType::BOOLEAN},
	             {"lease_id", LogicalType::VARCHAR},
	             {"members", LogicalType::UBIGINT},
	             {"last_refresh", LogicalType::TIMESTAMP_TZ},
	             {"watching", LogicalType::BOOLEAN},
	             {"error", LogicalType::VARCHAR}},
	            types, names);
}

unique_ptr<GlobalTableFunctionState> EtcdStatusInit(ClientContext &context, TableFunctionInitInput &) {
	auto state = make_uniq<RowsState>();
	auto membership = EtcdMembership::Get(*context.db);
	if (membership) {
		auto status = membership->Status();
		auto text = [](const string &value) {
			return value.empty() ? Value(LogicalType::VARCHAR) : Value(value);
		};
		state->rows.push_back({Value(status.endpoint), Value(status.prefix), text(status.address),
		                       Value::BOOLEAN(status.registered), text(status.lease_id), Value::UBIGINT(status.members),
		                       status.refreshed ? Value::TIMESTAMPTZ(timestamp_tz_t(status.last_refresh))
		                                        : Value(LogicalType::TIMESTAMP_TZ),
		                       Value::BOOLEAN(status.watching), text(status.error)});
	}
	return std::move(state);
}

} // namespace

TableFunction GetClusterMembersFunction() {
	return TableFunction("skein_cluster_members", {}, RowsFunction, ClusterMembersBind, ClusterMembersInit);
}

TableFunction GetEtcdStatusFunction() {
	return TableFunction("skein_etcd_status", {}, RowsFunction, EtcdStatusBind, EtcdStatusInit);
}

} // namespace skein
