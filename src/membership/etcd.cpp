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
#include "duckdb/planner/extension_callback.hpp"
#include "duckdb/main/database.hpp"

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/errno.pb.h>

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <fstream>
#include <mutex>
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
	//! given, so that what is read is what was there at once
	vector<std::pair<string, string>> Range(const string &prefix, const string &revision = string()) {
		auto response =
		    Call("/v3/kv/range", "{\"key\":" + JsonQuote(Base64(prefix)) +
		                             ",\"range_end\":" + JsonQuote(Base64(PrefixEnd(prefix))) +
		                             (revision.empty() ? string() : ",\"revision\":" + JsonQuote(revision)) + "}");
		vector<std::pair<string, string>> result;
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

private:
	//! POSTs `body` to `path` of the first endpoint that takes it, with the token of the configured user. Throws
	//! IOException with what etcd said, or with why none of the endpoints could be reached.
	JsonValue Call(const string &path, const string &body) {
		if (config.user.empty()) {
			return Post(path, body, string());
		}
		if (token.empty()) {
			Authenticate();
		}
		try {
			return Post(path, body, token);
		} catch (EtcdRefused &refused) {
			// the token ran out, or is one of an etcd that restarted
			if (refused.status != 401) {
				throw;
			}
		}
		Authenticate();
		return Post(path, body, token);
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

	JsonValue Post(const string &path, const string &body, const string &authorization) {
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
string MemberValue(const string &address, const string &node_id) {
	return "{\"address\":" + JsonQuote(address) + ",\"node_id\":" + JsonQuote(node_id) +
	       ",\"skein_version\":" + JsonQuote(SKEIN_VERSION) + "}";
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
		return true;
	} catch (std::exception &) {
		return false;
	}
}

//! Set on the thread of a membership: the statements it runs to apply the configuration do not wait for it
thread_local bool on_config_thread = false;

} // namespace

struct EtcdMembership::State {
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
	string address;
	string node_id;
	vector<ClusterMember> members;
	EtcdStatus status;
	std::thread thread;

	//! The configuration; null without skein_etcd_config_prefix. Its snapshot is the thread's own.
	shared_ptr<ConfigApplier> applier;
	bool have_snapshot = false;
	ConfigSnapshot snapshot;
	string snapshot_source;

	void Run();
	void Round(const string &address, const string &node_id);
	//! Reads the configuration when it changed, and applies it
	void ConfigRound();
	void WriteCache() const;
	bool ReadCache(ConfigSnapshot &cached) const;
	//! Asks for a round and waits for its membership part
	void Sync();
	void WaitForConfig();
	void RevokeLease();
};

void EtcdMembership::State::Round(const string &self, const string &self_id) {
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
	try {
		const auto key = config.prefix + self;
		// (twice when the key is gone though the lease is there: somebody deleted it)
		for (idx_t pass = 0; pass < 2 && !read; pass++) {
			if (registers) {
				if (!lease.empty() && pass == 0 && !client.KeepAlive(lease)) {
					lease.clear();
				}
				if (lease.empty() || pass == 1) {
					if (lease.empty()) {
						lease = client.Grant();
					}
					try {
						client.Put(key, MemberValue(self, self_id), lease);
					} catch (std::exception &) {
						// whatever is wrong with the lease, the next round takes a new one
						lease.clear();
						throw;
					}
				}
			}
			found.clear();
			present = false;
			for (auto &kv : client.Range(config.prefix)) {
				ClusterMember member;
				if (!ParseMember(config.prefix, kv.first, kv.second, member)) {
					continue;
				}
				present = present || member.address == self;
				found.push_back(std::move(member));
			}
			read = !registers || present;
		}
		if (!read) {
			throw IOException("etcd %s: the key of this node, %s, is not there after it was written", client.Endpoint(),
			                  key);
		}
	} catch (std::exception &ex) {
		error = ErrorData(ex).RawMessage();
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
	auto next_round = Clock::now();
	auto next_poll = Clock::now();
	on_config_thread = true;
	std::unique_lock<std::mutex> guard(lock);
	while (!stop) {
		const auto round = requested;
		const bool asked = requested > done;
		const auto config_round = config_requested;
		const bool config_asked = config_requested > config_done;
		const auto self = address;
		const auto self_id = node_id;
		guard.unlock();
		const auto now = Clock::now();
		const bool member_due = asked || now >= next_round;
		if (member_due) {
			Round(self, self_id);
			next_round = Clock::now() + interval;
			// (before the configuration: the SET that waits for this must not wait for statements, which may need
			// the worker it runs on)
			guard.lock();
			done = round;
			wake.notify_all();
			guard.unlock();
		}
		guard.lock();
		if (!stop && applier && (now >= next_poll || config_asked)) {
			applying = true;
			guard.unlock();
			ConfigRound();
			next_poll = Clock::now() + poll;
			guard.lock();
			applying = false;
			config_done = MaxValue(config_done, config_round);
			wake.notify_all();
		}
		if (stop) {
			break;
		}
		auto until = applier ? MinValue(next_round, next_poll) : next_round;
		wake.wait_until(guard, until, [&]() { return stop || requested > done || config_requested > config_done; });
	}
	if (revoke_on_exit) {
		guard.unlock();
		RevokeLease();
	}
}

void EtcdMembership::State::ConfigRound() {
	string error;
	try {
		auto generation = client.Get(config.config_prefix + "generation");
		const auto revision = generation.found ? generation.mod_revision : string("none");
		if (!have_snapshot || snapshot_source != "etcd" || revision != snapshot.generation_revision) {
			ConfigSnapshot read;
			read.generation = generation.found ? generation.value : string();
			read.generation_revision = revision;
			const auto generation_key = config.config_prefix + "generation";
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
	} catch (std::exception &ex) {
		// (a revision compacted between the two reads is read again at the next poll)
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
};

class ConfigGateCallback : public ExtensionCallback {
public:
	void OnConnectionOpened(ClientContext &context) override {
		EtcdMembership::GateStatements(context);
	}
};

} // namespace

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

vector<ClusterMember> EtcdMembership::Members() const {
	std::lock_guard<std::mutex> guard(state->lock);
	return state->members;
}

EtcdStatus EtcdMembership::Status() const {
	std::lock_guard<std::mutex> guard(state->lock);
	return state->status;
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
	             {"self", LogicalType::BOOLEAN}},
	            types, names);
}

unique_ptr<GlobalTableFunctionState> ClusterMembersInit(ClientContext &context, TableFunctionInitInput &) {
	auto state = make_uniq<RowsState>();
	auto membership = EtcdMembership::Get(*context.db);
	if (membership) {
		const auto self = membership->Status().address;
		for (auto &member : membership->Members()) {
			state->rows.push_back({Value(member.address), Value(member.node_id), Value(member.skein_version),
			                       Value::BOOLEAN(member.address == self)});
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
		                       text(status.error)});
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
