#include "skein/membership/nodes.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"

namespace skein {

using namespace duckdb;

vector<NodeAddress> ParseNodeList(const string &list) {
	vector<NodeAddress> result;
	for (auto &part : StringUtil::Split(list, ',')) {
		auto entry = part;
		StringUtil::Trim(entry);
		if (entry.empty()) {
			continue;
		}
		auto colon = entry.rfind(':');
		NodeAddress address;
		bool valid = colon != string::npos && colon > 0 && colon + 1 < entry.size();
		if (valid) {
			address.host = entry.substr(0, colon);
			// A host name or an IPv4 address; anything else is a typo (a missing comma, a stray space)
			valid = address.host.find_first_not_of(
			            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-_") == string::npos;
		}
		if (valid) {
			auto port = entry.substr(colon + 1);
			valid = port.size() <= 5 && port.find_first_not_of("0123456789") == string::npos;
			if (valid) {
				address.port = std::stoi(port);
				valid = address.port > 0 && address.port <= 65535;
			}
		}
		if (!valid) {
			throw InvalidInputException("skein_cluster_nodes: '%s' is not host:port", entry);
		}
		result.push_back(std::move(address));
	}
	return result;
}

vector<NodeAddress> ClusterNodes(ClientContext &context) {
	Value value;
	if (!context.TryGetCurrentSetting("skein_cluster_nodes", value) || value.IsNull()) {
		return {};
	}
	return ParseNodeList(value.ToString());
}

} // namespace skein
